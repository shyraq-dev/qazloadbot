import asyncio
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

os.environ["BOT_TOKEN"] = "123:test"
import bot
from fast_upload import PART, upload


class Media(unittest.IsolatedAsyncioTestCase):
    async def test_photos(self):
        for url in ("https://www.instagram.com/p/a/", "https://www.tiktok.com/@a/photo/1", "https://vk.com/photo1_2"):
            buttons = bot.quality_keyboard("k", url).inline_keyboard
            self.assertIn("k|photo", [b.callback_data for row in buttons for b in row])
            with patch("platforms.metadata", return_value={"og:image": "https://cdn.example.org/a.jpg"}), \
                    patch.object(bot, "bot", AsyncMock()) as client, patch.object(bot, "safe_edit_message", AsyncMock()):
                await bot.download_and_send("1", 1, url, "photo")
                client.send_photo.assert_awaited_once()

    async def test_workers(self):
        active = peak = 0
        blocks = {}
        async def client(req):
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            await asyncio.sleep(.005)
            blocks[req.file_part] = req.bytes
            active -= 1
            return True
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "a.mp4"
            path.write_bytes(b"".join(bytes([i])*PART for i in range(21)) + b"end")
            result = await upload(client, path, 4)
            self.assertEqual(peak, 4)
            self.assertEqual(result.parts, 22)
            self.assertEqual(b"".join(blocks[i] for i in range(22)), path.read_bytes())

    async def test_missing(self):
        with patch.object(bot, "TELETHON_API_ID", 0), patch.object(bot, "telethon_reason", ""):
            await bot.init_telethon()
            self.assertIn("TELETHON_API_ID", bot.telethon_reason)
