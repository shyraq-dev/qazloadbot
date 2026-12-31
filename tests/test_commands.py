import os
import unittest
from unittest.mock import patch, AsyncMock, Mock
from xml.etree import ElementTree

os.environ.setdefault("BOT_TOKEN", "123:test")
import bot


class InfoPages(unittest.IsolatedAsyncioTestCase):
    async def test_commands(self):
        message = Mock(spec=bot.Message, chat=Mock())
        message.chat.id = -45
        with patch.object(bot, "safe_send_message", AsyncMock()) as send, \
                patch.multiple(bot, MAX_LINKS_PER_MESSAGE=7, CONCURRENT_DOWNLOADS=3, telethon_client=None):
            await bot.cmd_start(message)
            start = send.await_args.kwargs["text"]
            await bot.cmd_help(message)
            help_text = send.await_args.kwargs["text"]
            self.assertNotEqual(start, help_text)
            for term in ("Spotify", "Suno", "Өз аудиоңа"):
                self.assertNotIn(term, help_text)
            self.assertIn("7 сілтеме", start)
            self.assertIn("3 файл", help_text)
            self.assertIn("өшірулі", help_text)
            self.assertEqual(send.await_args.args, ("-45",))

    async def test_navigation(self):
        for key in ("start", "help", "plus"):
            page = bot.info_page(key)
            ElementTree.fromstring("<root>" + page["text"] + "</root>")
            self.assertLess(len(page["text"]), 4096)
            self.assertEqual({b.callback_data for row in page["reply_markup"].inline_keyboard for b in row if b.callback_data.startswith("info:")},
                             {"info:start", "info:help", "info:plus"} - {"info:"+key})
        message = Mock(spec=bot.Message, chat=Mock())
        message.chat.id = -123
        message.message_id = 8
        callback = Mock(message=message, data="info:plus", answer=AsyncMock())
        with patch.object(bot, "safe_edit_message", AsyncMock()) as edit:
            await bot.navigate_info(callback)
            callback.answer.assert_awaited_once()
            self.assertEqual(edit.await_args.args, ("-123", 8))
            text = edit.await_args.kwargs["text"]
            for months, price in [(1,200),(3,400),(6,750),(9,900),(12,1200)]:
                self.assertIn(f"{months} ай — {price} ⭐", text)
