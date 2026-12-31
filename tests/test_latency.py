import asyncio
import os
import time
import unittest
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

os.environ["BOT_TOKEN"] = "123:test"
import bot


class Latency(unittest.IsolatedAsyncioTestCase):
    async def test_ack_does_not_block(self):
        started = asyncio.Event()
        async def ack(*args):
            await asyncio.wait_for(started.wait(), 1)
        async def download(*args, **kw):
            started.set()
        bot.PENDING_JOBS["test"] = ("5", 5, "url")
        cb = NS(data="test|720", message=NS(chat=NS(id=5), message_id=7),
                from_user=NS(id=5), answer=ack)
        with patch.object(bot, "download_and_send", download), patch.object(bot, "_edit_message", AsyncMock()):
            await bot.process_quality(cb)
        self.assertTrue(started.is_set())

    async def test_reuse(self):
        key = ("5", 5, "url", "720")
        bot._recent_files[key] = (time.monotonic()+30, "existing", "clip.mp4", 123)
        self.addCleanup(bot._recent_files.clear)
        with patch.object(bot, "bot", AsyncMock()) as client, patch.object(
                bot, "safe_edit_message", AsyncMock()), patch.object(
                bot, "save_download_record", AsyncMock()), patch.object(bot, "run_ydl_in_thread") as fetch:
            await bot.download_and_send("5", 2, "url", "720", 5)
            fetch.assert_not_called()
            self.assertEqual(client.send_video.call_args.kwargs["video"], "existing")

    def test_format(self):
        from yt_dlp import YoutubeDL
        with YoutubeDL({"quiet": True}) as ydl:
            selector = ydl.build_format_selector(bot.build_ydl_opts("x", "720", None)["format"])
            formats = [dict(format_id="one", height=720, ext="mp4", vcodec="h264", acodec="aac")]
            self.assertEqual(next(iter(selector(dict(formats=formats))))["format_id"], "one")
