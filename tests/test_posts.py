import os
import unittest
import tempfile
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

os.environ["BOT_TOKEN"] = "123:test"
import bot


def message(url):
    return NS(text=url, from_user=NS(id=1), sender_chat=None, chat=NS(id=1, type="private"))


class Posts(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.client = self.enterContext(patch.object(bot, "bot", AsyncMock()))
        self.send = self.enterContext(patch.object(bot, "safe_send_message", AsyncMock()))
        self.tags = self.enterContext(patch("platforms.metadata"))
        self.addCleanup(bot.PENDING_JOBS.clear)

    async def test_auto(self):
        a, b = "https://x.ggpht.com/a", "https://x.ggpht.com/b"
        self.tags.return_value = {"_images": [a, a, b]}
        for url in ("youtube.com/post/aa", "instagram.com/p/a/", "vk.com/photo1_2", "tiktok.com/@a/photo/123"):
            self.client.reset_mock()
            await bot.handle_message(message("https://" + url))
            self.assertEqual(self.client.send_photo.await_count, 2)
        self.send.assert_not_awaited()

    async def test_video(self):
        self.tags.return_value = {"og:video": "https://x/video", "og:image": "https://x/cover"}
        await bot.handle_message(message("https://instagram.com/p/a/"))
        self.client.send_photo.assert_not_awaited()
        self.send.assert_awaited_once()

    async def test_threads(self):
        self.tags.return_value = {"og:video": "https://x.fbcdn.net/v.mp4", "og:image": "https://x.fbcdn.net/p.jpg"}
        await bot.handle_message(message("https://threads.com/@a/post/abc"))
        rows = self.client.send_video.call_args.kwargs["reply_markup"].inline_keyboard
        for button in rows[-1]:
            with patch.object(bot, "download_and_send", AsyncMock()) as fetch:
                await bot.process_quality(NS(data=button.callback_data, message=message(""), from_user=NS(id=1), answer=AsyncMock()))
                if button.text == "Дыбыс":
                    fetch.assert_awaited_once()
        self.client.send_photo.assert_awaited_once()

    async def test_private_media(self):
        with tempfile.TemporaryDirectory() as d, patch.object(bot, "DB_PATH", d + "/db"):
            for kind in ("video", "photo"):
                m = message("https://suno.com/song/test")
                file = NS(file_id="uploaded")
                setattr(m, kind, [file] if kind == "photo" else file)
                await bot.handle_message(m)
                await bot.handle_message(message(m.text))
                getattr(self.client, "send_" + kind).assert_awaited_once()
