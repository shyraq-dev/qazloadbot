import json
import unittest
from unittest.mock import AsyncMock, patch
from aiogram.exceptions import TelegramBadRequest
from aiogram.methods import SendPhoto
from platforms import handle_platform
from threads_post import PostParser, content

IMAGE = "https://a.cdninstagram.com/a.jpg"
VIDEO = "https://b.fbcdn.net/a.mp4"
URL = "https://www.threads.com/@a/post/ABC"


class Threads(unittest.IsolatedAsyncioTestCase):
    async def test_mixed(self):
        parser = PostParser("/@a/post/ABC")
        data = [{"code":"XYZ","caption":{"text":"Other"}},
                {"code":"ABC","caption":{"text":"А & Б"},"carousel_media":[
                    {"image_versions2":{"candidates":[{"url": IMAGE}]}},
                    {"video_versions":[{"url": VIDEO}]}]}]
        parser.feed('<script type="application/json">' + json.dumps(data) + '</script>')
        self.assertEqual(parser.text, "А & Б")
        client, send = AsyncMock(), AsyncMock()
        with patch("platforms.metadata", return_value={"_media": parser.media, "_text":parser.text}):
            await handle_platform(client, send, "1", URL)
        self.assertEqual(send.call_args.args[1], "А &amp; Б")
        self.assertEqual(client.send_document.call_args.kwargs["document"].data, "А & Б".encode())
        client.send_photo.assert_awaited_once()
        client.send_video.assert_awaited_once()

    async def test_text_only(self):
        client, send = AsyncMock(), AsyncMock()
        with patch("platforms.metadata", return_value={"og:description":"Жазба"}):
            await handle_platform(client, send, "1", "https://threads.net/t/ABC")
        client.send_document.assert_awaited_once()
        client.send_photo.assert_not_awaited()

    async def test_continue_on_failure(self):
        client, send = AsyncMock(), AsyncMock()
        client.send_photo.side_effect = [TelegramBadRequest(method=SendPhoto(chat_id=1, photo=IMAGE),message="bad"), None]
        with patch("platforms.metadata", return_value={"_images":[IMAGE, IMAGE+"2"]}), \
                patch("platforms.aiohttp.ClientSession",side_effect=TimeoutError):
            await handle_platform(client, send, "1", URL)
        self.assertEqual(client.send_photo.await_count, 2)

    def test_untrusted(self):
        self.assertEqual(content({"og:video":"https://a.fbcdn.net.fake.org/file"}), ("", []))

    async def test_alternate_host(self):
        client, send = AsyncMock(), AsyncMock()
        with patch("platforms.metadata", side_effect=[{}, {"og:video": VIDEO}]) as fetch:
            await handle_platform(client, send, "1", URL + "?x=123")
            self.assertEqual(fetch.call_args.args[1], "https://www.threads.net/@a/post/ABC")
        client.send_video.assert_awaited_once()
