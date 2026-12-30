import unittest
import os
from unittest.mock import AsyncMock, MagicMock, patch
from types import SimpleNamespace as NS
os.environ["BOT_TOKEN"] = "123:test"
import bot
import sources
from spotify_info import track_info


class Sources(unittest.IsolatedAsyncioTestCase):
    def test_drive(self):
        link = sources.drive_link("https://drive.google.com/file/d/abcdefgh/view?resourcekey=key")
        self.assertIn("id=abcdefgh", link)
        self.assertIn("resourcekey=key", link)
        self.assertIsNone(sources.drive_link("https://drive.google.com.fake/uc?id=abcdefgh"))
        with self.assertRaises(ValueError):
            sources.drive_link("https://drive.google.com/drive/folders/abcdefgh")

    async def test_pin(self):
        with patch("sources.metadata", return_value={"og:image":"https://i.pinimg.com/a.jpg"}), \
                patch.object(bot,"bot",AsyncMock()) as client:
            await bot.handle_message(NS(chat=NS(id=1,type="private"), sender_chat=None,
                                        from_user=NS(id=1),text="https://pin.it/abcd?x=1"))
            client.send_photo.assert_awaited_once()
        self.assertIsNone(sources.pin_media({"image":"https://i.pinimg.com.fake/a"}))

    async def test_provider_order(self):
        bad = NS(returncode=1, communicate=AsyncMock(return_value=(b"",None)))
        good = NS(returncode=0, communicate=AsyncMock(return_value=(b'{"og:title":"Test"}',None)))
        with patch.dict(os.environ, SPOTIFY_CLIENT_ID="id", SPOTIFY_CLIENT_SECRET="secret",
                        SPOTDL_PYTHON="one", SAVIFY_PYTHON="two"), \
                patch("asyncio.create_subprocess_exec",side_effect=[bad,good]) as run:
            info = await track_info("https://open.spotify.com/track/" + "a"*22)
            self.assertEqual(info["og:title"], "Test")
            self.assertEqual([c.args[2] for c in run.call_args_list], ["spotdl","savify"])

    async def test_drive_content(self):
        import tempfile
        from pathlib import Path

        async def chunks(size):
            yield b"abc"
            yield b"def"

        response = NS(status=200, content_type="application/octet-stream", content_length=None,
                      content_disposition=NS(filename="../test.bin"), content=NS(iter_chunked=chunks))
        with tempfile.TemporaryDirectory() as tmp, patch("sources.aiohttp.ClientSession") as session:
            session.return_value.__aenter__.return_value = MagicMock()
            session.return_value.__aenter__.return_value.get.return_value.__aenter__.return_value = response
            url = "https://drive.usercontent.google.com/download?id=abcdefgh"
            path = await sources.drive_file(url, Path(tmp), 6)
            self.assertEqual(path, Path(tmp)/"test.bin")
            self.assertEqual(path.read_bytes(), b"abcdef")
            path.unlink()
            with self.assertRaises(ValueError):
                await sources.drive_file(url, Path(tmp), 5)
            response.content_type = "text/html"
            with self.assertRaises(ValueError):
                await sources.drive_file(url, Path(tmp), 10)
