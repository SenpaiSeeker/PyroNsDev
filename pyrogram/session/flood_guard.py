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

from __future__ import annotations

import asyncio
import math
import random
import time

from pyrogram.errors import FloodWait


class FloodGuard:
    SEND_METHODS = frozenset({
        "messages.SendMessage",
        "messages.SendMedia",
        "messages.SendMultiMedia",
        "messages.SendInlineBotResult",
        "messages.SendScheduledMessages",
        "messages.SendQuickReplyMessages",
        "messages.SendWebViewResultMessage",
        "messages.ForwardMessages",
    })
    EDIT_METHODS = frozenset({
        "messages.EditMessage",
        "messages.EditInlineBotMessage",
    })
    JOIN_METHODS = frozenset({
        "channels.JoinChannel",
        "channels.InviteToChannel",
        "messages.ImportChatInvite",
        "messages.AddChatUser",
        "chatlists.JoinChatlistInvite",
    })
    PACING = {
        "send": (1.5, 0.8),
        "edit": (0.75, 0.35),
        "join": (3.0, 1.0),
    }
    PEER_FLOOD_BASE = 900.0
    PEER_FLOOD_MAX = 21600.0
    PEER_FLOOD_RESET = 21600.0
    FLOOD_PAD_MIN = 0.5
    FLOOD_PAD_MAX = 5.0

    def __init__(self):
        self._lock = asyncio.Lock()
        self._cooldown_until = 0.0
        self._next_slot = {}
        self._peer_flood_count = 0
        self._last_peer_flood = 0.0

    @staticmethod
    def method_name(query):
        name = str(getattr(query, "QUALNAME", "") or "")
        for prefix in ("pyrogram.raw.", "raw."):
            if name.startswith(prefix):
                name = name[len(prefix):]
        if name.startswith("functions."):
            name = name[len("functions."):]
        return name

    @classmethod
    def kind_for(cls, name):
        if name in cls.SEND_METHODS:
            return "send"
        if name in cls.EDIT_METHODS:
            return "edit"
        if name in cls.JOIN_METHODS:
            return "join"
        return None

    def remaining(self):
        left = self._cooldown_until - time.monotonic()
        return left if left > 0 else 0.0

    def note_flood(self, amount):
        try:
            amount = float(amount)
        except (TypeError, ValueError):
            amount = 1.0
        if amount < 1.0:
            amount = 1.0
        pad = min(
            self.FLOOD_PAD_MAX,
            max(self.FLOOD_PAD_MIN, amount * 0.05),
        )
        pad += random.uniform(0.1, 0.5)
        until = time.monotonic() + amount + pad
        if until > self._cooldown_until:
            self._cooldown_until = until
        return until

    def note_peer_flood(self):
        now = time.monotonic()
        if now - self._last_peer_flood > self.PEER_FLOOD_RESET:
            self._peer_flood_count = 0
        self._peer_flood_count += 1
        self._last_peer_flood = now
        delay = min(
            self.PEER_FLOOD_MAX,
            self.PEER_FLOOD_BASE
            * (2 ** min(self._peer_flood_count - 1, 8)),
        )
        until = now + delay + random.uniform(0.0, 5.0)
        if until > self._cooldown_until:
            self._cooldown_until = until
        return delay

    async def _reserve(self, kind):
        base, jitter = self.PACING[kind]
        async with self._lock:
            now = time.monotonic()
            slot = max(now, self._next_slot.get(kind, 0.0))
            self._next_slot[kind] = (
                slot + base + random.uniform(0.0, jitter)
            )
            return slot

    async def prepare(self, query, sleep_threshold):
        threshold = sleep_threshold
        if threshold is None or threshold < 0:
            threshold = 0
        kind = self.kind_for(self.method_name(query))
        reserved = False
        while True:
            remaining = self.remaining()
            if remaining > 0:
                if remaining > threshold:
                    raise FloodWait(
                        value=max(1, math.ceil(remaining))
                    )
                await asyncio.sleep(remaining + 0.05)
                reserved = False
                continue
            if kind is None or reserved:
                return
            slot = await self._reserve(kind)
            reserved = True
            delay = slot - time.monotonic()
            if delay > 0:
                await asyncio.sleep(delay)
                continue
