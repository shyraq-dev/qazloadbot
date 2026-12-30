import asyncio
import os
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

os.environ["BOT_TOKEN"] = "123:test"
import bot


class Shutdown(unittest.IsolatedAsyncioTestCase):
    async def test_cancel_during_fragment_write(self):
        started = asyncio.Event()
        release = threading.Event()
        finished = threading.Event()
        loop = asyncio.get_running_loop()
        paths = []
        errors = []

        class FakeYDL:
            def __init__(self, opts):
                self.opts = opts

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                finished.set()

            def extract_info(self, url, download):
                path = Path(self.opts["outtmpl"]).parent / "video.part-Frag80.part"
                paths.append(path)
                loop.call_soon_threadsafe(started.set)
                release.wait(3)
                try:
                    path.write_bytes(b"fragment")
                except OSError as exc:
                    errors.append(exc)
                for hook in self.opts["progress_hooks"]:
                    hook({"status": "downloading"})

        with patch.object(bot, "YoutubeDL", FakeYDL), patch.object(bot, "make_progress_hook", return_value=None):
            task = asyncio.create_task(bot.download_and_send("1", 2, "https://example.org/test", "auto"))
            await asyncio.wait_for(started.wait(), 3)
            task.cancel()
            await asyncio.sleep(0)
            task.cancel()
            await asyncio.sleep(0)
            release.set()
            with self.assertRaises(asyncio.CancelledError):
                await task
            await asyncio.to_thread(finished.wait, 3)
            self.assertFalse(errors)
            self.assertTrue(finished.is_set())
            self.assertFalse(paths[0].parent.exists())
