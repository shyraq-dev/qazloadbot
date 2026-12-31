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
            self.assertFalse(await bot.send_via_bot_api("1", 2, Path("video.mp4"), 42000000, drive_document_fallback=True))
            client.send_video.assert_awaited_once()
            self.assertEqual(client.send_video.call_args.kwargs["request_timeout"], 600)
            self.assertIn("растамады", edit.call_args.args[2])
            client.send_document.assert_not_awaited()

    async def test_drive_rejected_video_as_document(self):
        with patch.object(bot, "bot", AsyncMock()) as client, \
                patch.object(bot, "safe_edit_message", AsyncMock()):
            client.send_video.side_effect = bot.TelegramBadRequest(
                method=SendVideo(chat_id=1,video="file"), message="VIDEO_CONTENT_TYPE_INVALID")
            self.assertTrue(await bot.send_via_bot_api("-123", 2, Path("video.mp4"), 40125920,
                                                       drive_document_fallback=True))
            client.send_document.assert_awaited_once()
            self.assertEqual(client.send_document.await_args.kwargs["chat_id"], "-123")
