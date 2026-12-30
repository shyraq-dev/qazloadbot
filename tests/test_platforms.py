import unittest
from unittest.mock import AsyncMock, patch
from platforms import handle_platform, platform, Tags, threads_media


class Platforms(unittest.IsolatedAsyncioTestCase):
    def test_hosts(self):
        for host, name in [("www.threads.net", "Threads"), ("threads.com", "Threads"),
                           ("spotify.link", "Spotify"), ("open.spotify.com", "Spotify"),
                           ("suno.com", "Suno"), ("suno.com.fake.org", None)]:
            self.assertEqual(platform("https://" + host + "/x"), name)

    def test_tags(self):
        tags = Tags()
        tags.feed('<meta content="https://x.fbcdn.net/v?a=1&amp;b=2" property="og:video">')
        self.assertEqual(threads_media(tags.values), ("video", "https://x.fbcdn.net/v?a=1&b=2"))
        self.assertIsNone(threads_media({"og:image": "https://x.fbcdn.net.fake.org/a"}))

    async def test_music(self):
        for host in ("open.spotify.com", "suno.com"):
            send = AsyncMock()
            with patch("platforms.metadata", return_value={"og:title": "A & B"}):
                self.assertTrue(await handle_platform(AsyncMock(), send, "1", f"https://{host}/song/x"))
            self.assertIn("A &amp; B", send.call_args.args[1])

    async def test_threads(self):
        for kind, key in [("video", "og:video"), ("photo", "og:image")]:
            bot = AsyncMock()
            with patch("platforms.metadata", return_value={key: "https://x.cdninstagram.com/file"}):
                await handle_platform(bot, AsyncMock(), "1", "https://threads.com/@a/post/x")
            getattr(bot, "send_" + kind).assert_awaited_once()

    async def test_fallback(self):
        send = AsyncMock()
        with patch("platforms.metadata", side_effect=TimeoutError):
            await handle_platform(AsyncMock(), send, "1", "https://threads.net/@a/post/x")
        send.assert_awaited_once()
