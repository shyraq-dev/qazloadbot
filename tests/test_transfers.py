import asyncio
import os
import tempfile
import unittest
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

os.environ["BOT_TOKEN"] = "123:test"
import bot
from platforms import personal_audio


class Transfers(unittest.IsolatedAsyncioTestCase):
    async def test_private(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(bot, "DB_PATH", tmp + "/db"), \
                patch.object(bot, "safe_send_message", AsyncMock()), patch.object(bot, "bot", AsyncMock()) as client:
            for url in ("https://suno.com/song/abc", "https://open.spotify.com/track/abc"):
                message = NS(from_user=NS(id=8), sender_chat=None, chat=NS(id=8, type="private"),
                             text=None, caption=url, audio=NS(file_id="stored"))
                await bot.handle_message(message)
                self.assertIsNone(await personal_audio(bot.DB_PATH, 7, url))
                message.audio = None
                message.text = url + "?si=123"
                await bot.handle_message(message)
                client.send_audio.assert_awaited_with(chat_id="8", audio="stored")
                message.text = "/unknown " + url
                await bot.handle_message(message)
                self.assertEqual(await personal_audio(bot.DB_PATH, 8, url), ("audio", "stored"))

    async def test_parallel(self):
        active = 0
        ready = asyncio.Event()
        async def fake(*args):
            nonlocal active
            active += 1
            if active == 3:
                ready.set()
            await asyncio.wait_for(ready.wait(), 2)
            return True
        with patch.object(bot, "handle_platform", fake), patch.object(bot.plus, "active", return_value=True):
            await bot.handle_message(NS(from_user=NS(id=8), sender_chat=None, chat=NS(id=-8, type="group"),
                                        text="https://suno.com/a https://threads.net/b https://spotify.com/c"))

    def test_fragments(self):
        self.assertEqual(bot.build_ydl_opts("x", "auto", None)["concurrent_fragment_downloads"], 4)
