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
        with patch.object(bot, "btch", return_value=None), patch("sources.metadata", return_value={"og:image":"https://i.pinimg.com/a.jpg"}), \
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
        with tempfile.TemporaryDirectory() as tmp, patch("sources.provider", return_value={}), patch("sources.aiohttp.ClientSession") as session:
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

    async def test_nested_responses(self):
        nested = {"success":True,"result":{"image":"https://i.pinimg.com/cover.jpg",
            "videos":{"playlist":{"width":900,"url":"https://v.pinimg.com/a.m3u8"},
                      "high":{"width":720,"url":"https://v.pinimg.com/a.mp4"}}}}
        self.assertEqual(sources.pin_media(nested), ("video","https://v.pinimg.com/a.mp4"))
        self.assertEqual(sources.pin_media({"images":{"original":"https://i.pinimg.com/a.jpg"}}),
                         ("image","https://i.pinimg.com/a.jpg"))
        self.assertFalse(sources.allowed("https://drive.google.com@evil.example/a"))
        self.assertFalse(sources.allowed("https://v.pinimg.com.evil.example/a",True))

    async def test_drive_provider_first(self):
        import tempfile
        from pathlib import Path
        link = sources.drive_link("https://drive.google.com/file/u/1/d/abcdefgh/view?resourcekey=abc")
        direct = "https://drive.usercontent.google.com/download?id=abcdefgh&confirm=t"
        with tempfile.TemporaryDirectory() as folder, patch("sources.provider",return_value={
                "filename":"test.bin","downloadUrl":direct}) as lookup, patch("sources.fetch_file",
                side_effect=[sources.Unavailable(), "fallback"]) as fetch:
            self.assertEqual(await sources.drive_file(link,Path(folder),100),"fallback")
            lookup.assert_awaited_once_with("gdrive","https://drive.google.com/file/d/abcdefgh/view?resourcekey=abc")
            self.assertEqual([c.args[0] for c in fetch.await_args_list],[direct,link])

    async def test_pin_video_delivery(self):
        from pathlib import Path
        with patch.object(bot,"btch",return_value=("video","https://v.pinimg.com/test.mp4")), \
                patch.object(bot,"pin_file",return_value=Path(__file__)), \
                patch.object(bot,"send_via_bot_api",AsyncMock()) as send, patch.object(bot,"bot",AsyncMock()):
            await bot.handle_message(NS(chat=NS(id=-11,type="group"), sender_chat=None,
                                        from_user=NS(id=1),text="https://pin.it/abcd"))
            self.assertEqual(send.await_args.args[0],"-11")

    async def test_drive_confirmation(self):
        import tempfile
        from pathlib import Path
        async def chunks(body):
            yield body
        def reply(kind, body):
            obj = MagicMock()
            obj.__aenter__.return_value = NS(status=200,content_type=kind,content_length=None,
                content_disposition=None,content=NS(read=True,iter_chunked=lambda size:chunks(body)))
            return obj
        page = b'<form id="download-form" action="https://drive.usercontent.google.com/download"><input type="hidden" name="confirm" value="t"></form>'
        with tempfile.TemporaryDirectory() as folder, patch("sources.aiohttp.ClientSession") as session:
            client = MagicMock()
            session.return_value.__aenter__.return_value = client
            client.get.side_effect=[reply("text/html",page),reply("application/octet-stream",b"file")]
            path=await sources.fetch_file("https://drive.google.com/uc?id=abcdefgh",Path(folder),20,"ok.bin")
            self.assertEqual(path.read_bytes(),b"file")
            self.assertTrue(client.get.call_args.args[0].endswith("?confirm=t"))

    async def test_drive_second_google_route(self):
        import tempfile
        from pathlib import Path
        url = sources.drive_link("https://drive.google.com/file/d/abcdefgh/view?usp=drivesdk&resourcekey=test")
        with tempfile.TemporaryDirectory() as folder, patch("sources.provider",return_value={}), \
                patch("sources.fetch_file",side_effect=[TimeoutError(), "file"]) as fetch:
            self.assertEqual(await sources.drive_file(url, Path(folder), 100), "file")
            last = fetch.await_args.args[0]
            self.assertTrue(last.startswith("https://drive.google.com/uc?"))
            self.assertIn("resourcekey=test", last)
