"""Offline Telethon startup tests. Never open a real session."""
import os
import unittest
from unittest.mock import AsyncMock, patch

os.environ["BOT_TOKEN"] = "123:test"
import bot


class TelethonStartup(unittest.IsolatedAsyncioTestCase):
    async def test_unverified_session_is_closed(self):
        client = AsyncMock()
        client.is_user_authorized.return_value = False
        with patch.multiple(bot, TELETHON_API_ID=1, TELETHON_API_HASH="test",
                            TELETHON_SESSION="test.session", telethon_client=None,
                            telethon_reason=""), patch("telethon.TelegramClient", return_value=client):
            await bot.init_telethon()
            client.disconnect.assert_awaited_once()
            self.assertIsNone(bot.telethon_client)
            client.send_message.assert_not_called()

    async def test_only_original_group(self):
        client = AsyncMock()
        with patch.object(bot, "telethon_client", client), patch.object(bot, "safe_edit_message", AsyncMock()), \
                patch.object(bot, "upload", AsyncMock()), patch("telethon.utils.get_attributes", return_value=([], "text/plain")):
            from pathlib import Path
            for chat in (-1234, -1001234567890):
                client.send_file.reset_mock()
                self.assertTrue(await bot.send_via_telethon(str(chat), 1, Path(__file__), 100))
                client.send_file.assert_awaited_once()
                self.assertEqual(client.send_file.await_args.kwargs["entity"], chat)

    async def test_no_private_fallback(self):
        client = AsyncMock()
        client.get_me.return_value.bot = False
        with patch.object(bot, "telethon_client", client), patch.object(bot, "safe_edit_message", AsyncMock()), \
                patch.object(bot, "send_file_telethon", AsyncMock(side_effect=PermissionError)) as send:
            self.assertFalse(await bot.send_via_telethon("-123", 1, "file", 100))
            self.assertFalse(await bot.send_via_telethon("42", 1, "file", 100))
            send.assert_awaited_once_with(-123, "file")
            client.get_entity.assert_not_called()
