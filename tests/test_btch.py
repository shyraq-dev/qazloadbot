import os
import unittest
from unittest.mock import AsyncMock, patch
from types import SimpleNamespace
from platforms import handle_platform
from threads_post import canonical, combine, btch_media, content


class Btch(unittest.IsolatedAsyncioTestCase):
    def test_link(self):
        self.assertEqual(canonical("https://threads.com/@a/post/ABC/?x=1"),
                         "https://www.threads.com/@a/post/ABC")
        self.assertIsNone(canonical("https://threads.net.example.org/t/ABC"))

    async def test_library_video_and_page_text(self):
        data = b'{"type":"video","video":"https://v.fbcdn.net/a.mp4"}'
        proc = SimpleNamespace(returncode=0, communicate=AsyncMock(return_value=(data, None)))
        client, send = AsyncMock(), AsyncMock()
        with patch.dict(os.environ, BTCH_THREADS="1"), patch(
                "asyncio.create_subprocess_exec", return_value=proc), patch(
                "platforms.metadata", return_value={"og:description":"Сәлем"}):
            await handle_platform(client, send, "1", "https://threads.com/@a/post/ABC")
        self.assertEqual(client.send_video.call_args.kwargs["video"], "https://v.fbcdn.net/a.mp4")
        self.assertEqual(send.call_args.args[1], "Сәлем")

    def test_album(self):
        page = {"_images":["https://a.fbcdn.net/1","https://a.fbcdn.net/2"]}
        self.assertEqual(len(content(combine(page, ("photo",page["_images"][0],None)))[1]),2)

    async def test_missing_node(self):
        with patch.dict(os.environ, BTCH_THREADS="1"), patch(
                "asyncio.create_subprocess_exec", side_effect=FileNotFoundError):
            self.assertIsNone(await btch_media("https://threads.net/t/ABC"))
