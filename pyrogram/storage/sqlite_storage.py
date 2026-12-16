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

import asyncio
import aiosqlite
import contextlib
import sqlite3
import time
from typing import List, Tuple, Any

from pyrogram import raw
from .storage import Storage
from .. import utils

# language=SQLite
SCHEMA = """
CREATE TABLE sessions
(
    dc_id     INTEGER PRIMARY KEY,
    api_id    INTEGER,
    test_mode INTEGER,
    auth_key  BLOB,
    date      INTEGER NOT NULL,
    user_id   INTEGER,
    is_bot    INTEGER
);

CREATE TABLE peers
(
    id             INTEGER PRIMARY KEY,
    access_hash    INTEGER,
    type           INTEGER NOT NULL,
    username       TEXT,
    phone_number   TEXT,
    last_update_on INTEGER NOT NULL DEFAULT (CAST(STRFTIME('%s', 'now') AS INTEGER))
);

CREATE TABLE version
(
    number INTEGER PRIMARY KEY
);

CREATE INDEX idx_peers_id ON peers (id);
CREATE INDEX idx_peers_username ON peers (username);
CREATE INDEX idx_peers_phone_number ON peers (phone_number);

CREATE TABLE usernames
(
    id       INTEGER,
    username TEXT
);

CREATE INDEX idx_usernames_id ON usernames (id);
CREATE INDEX idx_usernames_username ON usernames (username);

CREATE TRIGGER trg_peers_last_update_on
    AFTER UPDATE
    ON peers
BEGIN
    UPDATE peers
    SET last_update_on = CAST(STRFTIME('%s', 'now') AS INTEGER)
    WHERE id = NEW.id;
END;
"""


def get_input_peer(peer_id: int, access_hash: int, peer_type: str):
    if peer_type in ["user", "bot"]:
        return raw.types.InputPeerUser(
            user_id=peer_id,
            access_hash=access_hash
        )

    if peer_type == "group":
        return raw.types.InputPeerChat(
            chat_id=-peer_id
        )

    if peer_type in ["channel", "supergroup", "forum", "direct", "community"]:
        return raw.types.InputPeerChannel(
            channel_id=utils.get_channel_id(peer_id),
            access_hash=access_hash
        )

    raise ValueError(f"Invalid peer type: {peer_type}")


class SQLiteStorage(Storage):
    VERSION = 4
    USERNAME_TTL = 8 * 60 * 60

    def __init__(self, name: str):
        super().__init__(name)

        self.conn = None  # type: aiosqlite.Connection
        self._op_lock = None

    def _lock(self):
        if self._op_lock is None:
            self._op_lock = asyncio.Lock()
        return self._op_lock

    async def _run(self, factory):
        async with self._lock():
            try:
                return await factory()
            except (sqlite3.InterfaceError, sqlite3.OperationalError):
                with contextlib.suppress(Exception):
                    await self.conn.rollback()
                return await factory()

    async def _close_cursor(self, cursor):
        with contextlib.suppress(Exception):
            await cursor.close()

    async def create(self):
        await self.conn.executescript(SCHEMA)

        await self.conn.execute(
            "INSERT INTO version VALUES (?)",
            (self.VERSION,)
        )

        await self.conn.execute(
            "INSERT INTO sessions VALUES (?, ?, ?, ?, ?, ?, ?)",
            (2, None, None, None, 0, None, None)
        )

        await self.conn.commit()

    async def open(self):
        raise NotImplementedError

    async def save(self):
        await self.date(int(time.time()))
        await self.conn.commit()

    async def close(self):
        await self.conn.close()

    async def delete(self):
        raise NotImplementedError

    async def update_peers(self, peers: List[Tuple]):
        await self._run(lambda: self._update_peers(peers))

    async def _update_peers(self, peers: List[Tuple]):
        rows = []
        username_rows = []
        ids_with_usernames = set()

        for peer in peers:
            peer_id, access_hash, peer_type, username, phone_number = peer[:5]
            rows.append(
                (peer_id, access_hash, peer_type, username, phone_number)
            )

            names = peer[5] if len(peer) > 5 else None
            if names is None and username:
                names = [username]

            for name in names or []:
                if name:
                    username_rows.append((peer_id, name.lower()))
                    ids_with_usernames.add(peer_id)

        if rows:
            cursor = await self.conn.executemany(
                "INSERT INTO peers (id, access_hash, type, username, phone_number) "
                "VALUES (?, ?, ?, ?, ?) "
                "ON CONFLICT(id) DO UPDATE SET "
                "access_hash = CASE "
                "WHEN excluded.access_hash IS NULL OR excluded.access_hash = 0 "
                "THEN peers.access_hash ELSE excluded.access_hash END, "
                "type = excluded.type, "
                "username = COALESCE(NULLIF(excluded.username, ''), peers.username), "
                "phone_number = COALESCE(NULLIF(excluded.phone_number, ''), peers.phone_number)",
                rows,
            )
            await self._close_cursor(cursor)

        if username_rows:
            placeholders = ", ".join("?" for _ in ids_with_usernames)
            try:
                cursor = await self.conn.execute(
                    f"DELETE FROM usernames WHERE id IN ({placeholders})",
                    tuple(ids_with_usernames),
                )
                await self._close_cursor(cursor)
                cursor = await self.conn.executemany(
                    "REPLACE INTO usernames (id, username) VALUES (?, ?)",
                    username_rows,
                )
                await self._close_cursor(cursor)
                await self.conn.commit()
            except sqlite3.OperationalError:
                await self.conn.rollback()

    async def get_peer_by_id(self, peer_id: int):
        return await self._run(lambda: self._get_peer_by_id(peer_id))

    async def _get_peer_by_id(self, peer_id: int):
        cursor = await self.conn.execute(
            "SELECT id, access_hash, type FROM peers WHERE id = ?",
            (peer_id,)
        )
        try:
            r = await cursor.fetchone()
        finally:
            await self._close_cursor(cursor)

        if r is None:
            raise KeyError(f"ID not found: {peer_id}")

        return get_input_peer(*r)

    async def get_peer_by_username(self, username: str):
        return await self._run(lambda: self._get_peer_by_username(username))

    async def _get_peer_by_username(self, username: str):
        r = None

        try:
            cursor = await self.conn.execute(
                "SELECT p.id, p.access_hash, p.type, p.last_update_on "
                "FROM peers p JOIN usernames u ON p.id = u.id "
                "WHERE u.username = ? "
                "ORDER BY p.last_update_on DESC",
                (username,),
            )
            try:
                r = await cursor.fetchone()
            finally:
                await self._close_cursor(cursor)
        except sqlite3.OperationalError:
            r = None

        if r is None:
            cursor = await self.conn.execute(
                "SELECT id, access_hash, type, last_update_on FROM peers WHERE username = ?"
                "ORDER BY last_update_on DESC",
                (username,)
            )
            try:
                r = await cursor.fetchone()
            finally:
                await self._close_cursor(cursor)

        if r is None:
            raise KeyError(f"Username not found: {username}")

        if abs(time.time() - r[3]) > self.USERNAME_TTL:
            raise KeyError(f"Username not found: {username}")

        return get_input_peer(*r[:3])

    async def get_peer_by_phone_number(self, phone_number: str):
        return await self._run(lambda: self._get_peer_by_phone_number(phone_number))

    async def _get_peer_by_phone_number(self, phone_number: str):
        cursor = await self.conn.execute(
            "SELECT id, access_hash, type FROM peers WHERE phone_number = ?",
            (phone_number,)
        )
        try:
            r = await cursor.fetchone()
        finally:
            await self._close_cursor(cursor)

        if r is None:
            raise KeyError(f"Phone number not found: {phone_number}")

        return get_input_peer(*r)

    async def _get(self, attr):
        return await self._run(lambda: self._do_get(attr))

    async def _do_get(self, attr):
        cursor = await self.conn.execute(f"SELECT {attr} FROM sessions")
        try:
            r = await cursor.fetchone()
        finally:
            await self._close_cursor(cursor)
        return r[0]

    async def _set(self, attr, value: Any):
        return await self._run(lambda: self._do_set(attr, value))

    async def _do_set(self, attr, value: Any):
        cursor = await self.conn.execute(
            f"UPDATE sessions SET {attr} = ?",
            (value,)
        )
        await self._close_cursor(cursor)
        await self.conn.commit()

    async def dc_id(self, value: int = object):
        return await self._get("dc_id") if value == object else await self._set("dc_id", value)

    async def api_id(self, value: int = object):
        return await self._get("api_id") if value == object else await self._set("api_id", value)

    async def test_mode(self, value: bool = object):
        return await self._get("test_mode") if value == object else await self._set("test_mode", value)

    async def auth_key(self, value: bytes = object):
        return await self._get("auth_key") if value == object else await self._set("auth_key", value)

    async def date(self, value: int = object):
        return await self._get("date") if value == object else await self._set("date", value)

    async def user_id(self, value: int = object):
        return await self._get("user_id") if value == object else await self._set("user_id", value)

    async def is_bot(self, value: bool = object):
        return await self._get("is_bot") if value == object else await self._set("is_bot", value)

    async def version(self, value: int = object):
        if value == object:
            return await self._run(lambda: self._do_version_get())
        return await self._run(lambda: self._do_version_set(value))

    async def _do_version_get(self):
        cursor = await self.conn.execute(
            "SELECT number FROM version"
        )
        try:
            r = await cursor.fetchone()
        finally:
            await self._close_cursor(cursor)
        return r[0]

    async def _do_version_set(self, value: int):
        cursor = await self.conn.execute(
            "UPDATE version SET number = ?",
            (value,)
        )
        await self._close_cursor(cursor)
        await self.conn.commit()
