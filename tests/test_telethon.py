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
