import os
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

os.environ["BOT_TOKEN"] = "123:test"
import bot
from aiogram.methods import SendVideo


class UploadTimeout(unittest.IsolatedAsyncioTestCase):
    async def test_unconfirmed_upload_is_not_repeated(self):
        with patch.object(bot, "bot", AsyncMock()) as client, \
                patch.object(bot, "safe_edit_message", AsyncMock()) as edit, \
                patch.object(bot, "UPLOAD_TIMEOUT", 600):
            client.send_video.side_effect = bot.TelegramNetworkError(
                method=SendVideo(chat_id=1, video="file"), message="Request timeout error")
            self.assertFalse(await bot.send_via_bot_api("1", 2, Path("video.mp4"), 42000000))
            client.send_video.assert_awaited_once()
            self.assertEqual(client.send_video.call_args.kwargs["request_timeout"], 600)
            self.assertIn("растамады", edit.call_args.args[2])
