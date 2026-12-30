import asyncio
import os
import unittest
from unittest.mock import AsyncMock, patch

os.environ["BOT_TOKEN"] = "123:test"
import bot


class Progress(unittest.IsolatedAsyncioTestCase):
    async def test_progress_from_worker(self):
        loop = asyncio.get_running_loop()
        received = asyncio.Event()

        async def record(**kwargs):
            received.set()

        with patch.object(bot, "bot", AsyncMock()) as client, patch.object(
                bot.time, "time", return_value=100) as clock:
            client.edit_message_text.side_effect = record
            hook = bot.make_progress_hook("5", 3, loop)
            data = dict(status="downloading", downloaded_bytes=50, total_bytes=100)
            await asyncio.to_thread(hook, data)
            client.edit_message_text.assert_not_called()
            clock.return_value = 104
            await asyncio.to_thread(hook, data)
            await asyncio.wait_for(received.wait(), 2)
            await asyncio.to_thread(hook, {"status": "finished", "elapsed": 4})
            client.edit_message_text.assert_awaited_once()
            self.assertIn("50.0%", client.edit_message_text.call_args.kwargs["text"])
