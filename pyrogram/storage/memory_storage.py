#  Pyrogram - Telegram MTProto API Client Library for Python
#  Copyright (C) 2017-present Dan <https://github.com/delivrance>
#
#  This file is part of Pyrogram.
#
#  Pyrogram is free software: you can redistribute it and/or modify
#  it under the terms of the GNU Lesser General Public License as published
#  by the Free Software Foundation, either version 3 of the License, or
#  (at your option) any later version.
#
#  Pyrogram is distributed in the hope that it will be useful,
#  but WITHOUT ANY WARRANTY; without even the implied warranty of
#  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#  GNU Lesser General Public License for more details.
#
#  You should have received a copy of the GNU Lesser General Public License
#  along with Pyrogram.  If not, see <http://www.gnu.org/licenses/>.

import base64
import logging
import struct

import aiosqlite

from .sqlite_storage import SQLiteStorage

log = logging.getLogger(__name__)


class MemoryStorage(SQLiteStorage):
    def __init__(self, name: str, session_string: str = None):
        super().__init__(name)

        self.session_string = session_string

    @staticmethod
    def _normalize_session_string(session_string: str) -> str:
        if not isinstance(session_string, str):
            raise ValueError("Invalid session string: not a string.")

        cleaned = session_string.strip().strip("\"'").strip()
        cleaned = "".join(cleaned.split())
        cleaned = cleaned.rstrip("=")

        if not cleaned:
            raise ValueError("Invalid session string: empty.")

        allowed = (
            "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
            "abcdefghijklmnopqrstuvwxyz"
            "0123456789-_+/"
        )
        invalid = sorted({c for c in cleaned if c not in allowed})
        if invalid:
            raise ValueError(
                "Invalid session string: unexpected characters "
                f"{''.join(invalid[:8])!r}."
            )

        try:
            raw = base64.urlsafe_b64decode(
                cleaned + "=" * (-len(cleaned) % 4)
            )
        except Exception as e:
            raise ValueError(
                f"Invalid session string: {e} "
                "(truncated or corrupted; re-login required)."
            ) from e

        if len(raw) not in (263, 267, 271):
            raise ValueError(
                "Invalid session string: decoded "
                f"{len(raw)} bytes, expected 271 "
                "(truncated or corrupted; re-login required)."
            )

        return cleaned

    async def open(self):
        self.conn = await aiosqlite.connect(":memory:")
        await self.create()

        if self.session_string:
            normalized = self._normalize_session_string(self.session_string)
            raw = base64.urlsafe_b64decode(
                normalized + "=" * (-len(normalized) % 4)
            )

            if len(raw) in (263, 267):
                dc_id, test_mode, auth_key, user_id, is_bot = struct.unpack(
                    self.OLD_SESSION_STRING_FORMAT
                    if len(raw) == 263
                    else self.OLD_SESSION_STRING_FORMAT_64,
                    raw,
                )

                await self.dc_id(dc_id)
                await self.test_mode(test_mode)
                await self.auth_key(auth_key)
                await self.user_id(user_id)
                await self.is_bot(is_bot)
                await self.date(0)

                log.warning("You are using an old session string format. Use export_session_string to update")
                return

            dc_id, api_id, test_mode, auth_key, user_id, is_bot = struct.unpack(
                self.SESSION_STRING_FORMAT,
                raw,
            )

            await self.dc_id(dc_id)
            await self.api_id(api_id)
            await self.test_mode(test_mode)
            await self.auth_key(auth_key)
            await self.user_id(user_id)
            await self.is_bot(is_bot)
            await self.date(0)

    async def delete(self):
        pass
