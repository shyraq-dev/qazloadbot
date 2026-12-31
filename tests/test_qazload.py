import asyncio
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

os.environ["BOT_TOKEN"] = "123:test"
import bot


class Flow(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        bot.PENDING_JOBS.clear()
        self.cb = NS(data="id|720", message=NS(chat=NS(id=-1), message_id=4),
                     from_user=NS(id=9), answer=AsyncMock())
        bot.PENDING_JOBS["id"] = ("-1", 9, "https://example.org/video")
        self.download = self.enterContext(patch.object(bot, "download_and_send", AsyncMock()))
        self.enterContext(patch.object(bot, "safe_edit_message", AsyncMock()))
        self.enterContext(patch.object(bot, "_edit_message", AsyncMock()))

    async def test_owner(self):
        self.cb.from_user.id = 1
        await bot.process_quality(self.cb)
        self.assertIn("id", bot.PENDING_JOBS)
        self.download.assert_not_awaited()

    async def test_double_click(self):
        await asyncio.gather(bot.process_quality(self.cb), bot.process_quality(self.cb))
        self.download.assert_awaited_once_with("-1", 4, "https://example.org/video", "720", user_id=9)

    async def test_cancel(self):
        self.cb.data = "id|cancel"
        await bot.process_quality(self.cb)
        self.assertNotIn("id", bot.PENDING_JOBS)
        self.download.assert_not_awaited()

    def test_links(self):
        self.assertEqual(bot.find_links("https://example.org/a, https://example.org/a"), ["https://example.org/a"])

    async def test_prompt(self):
        with patch.object(bot, "safe_send_message", AsyncMock()) as send:
            await bot.handle_message(NS(from_user=NS(id=9), sender_chat=None, chat=NS(id=7),
                                        text="https://example.org/a"))
            rows = send.call_args.kwargs["reply_markup"].inline_keyboard
            self.assertTrue(rows[-1][0].callback_data.endswith("|cancel"))
            self.assertEqual(sum(map(len, rows)), 13)

    async def test_delivery(self):
        with patch.object(bot, "bot", AsyncMock()) as client:
            for name, method in [("a&b.mp4", "send_video"), ("a.mp3", "send_audio"),
                                 ("a.jpg", "send_photo"), ("a.bin", "send_document")]:
                self.assertTrue(await bot.send_via_bot_api("1", 1, Path(name), 123))
                getattr(client, method).assert_awaited_once()
            self.assertIn("a&amp;b", client.send_video.call_args.kwargs["caption"])

    async def test_large_file(self):
        with patch.object(bot, "telethon_client", None):
            self.assertFalse(await bot.send_via_telethon("1", 1, Path("a.mp4"), 100000000))

    async def test_database(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(bot, "DB_PATH", tmp + "/test.db"):
            await bot.init_db()
            await bot.init_db()
            await bot.save_download_record("1", "9", "url", "a.mp4", 25)
            db = sqlite3.connect(bot.DB_PATH)
            self.assertEqual(db.execute("SELECT user_id,size FROM downloads").fetchone(), ("9", 25))
            db.close()
