import asyncio
import os
import unittest
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

os.environ.setdefault("BOT_TOKEN","123:test")
import bot


class Cancel(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.edit = self.enterContext(patch.object(bot, "_edit_message", AsyncMock()))
        self.enterContext(patch.object(bot, "safe_send_message", AsyncMock()))
        self.msg = NS(chat=NS(id=-5), message_id=8, sender_chat=None, from_user=NS(id=7))

    async def test_stop_button(self):
        started = asyncio.Event()
        stopped = asyncio.Event()
        async def run(*args, **kwargs):
            try:
                await bot.current_transfer().update("50%")
                started.set()
                await asyncio.Event().wait()
            finally:
                stopped.set()
        bot.PENDING_JOBS["q"] = ("-5",7,"url")
        cb = NS(message=self.msg, from_user=NS(id=7), answer=AsyncMock(), data="q|720")
        with patch.object(bot,"download_and_send",run):
            task = asyncio.create_task(bot.process_quality(cb))
            await asyncio.wait_for(started.wait(),2)
            markup = self.edit.await_args.kwargs["reply_markup"]
            cb.data = markup.inline_keyboard[0][0].callback_data
            cb.from_user.id = 9
            await bot.stop_transfer(cb)
            self.assertFalse(stopped.is_set())
            cb.from_user.id = 7
            await bot.stop_transfer(cb)
            await asyncio.wait_for(task,2)
            self.assertTrue(stopped.is_set())
            self.assertIsNone(self.edit.await_args.kwargs["reply_markup"])
            self.assertIn("тоқтатылды",self.edit.await_args.args[2])
            self.assertFalse(bot.transfers)
            await bot.stop_transfer(cb)
            self.assertIn("аяқталған",cb.answer.await_args.args[0])

    async def test_command_scope_and_queue(self):
        release = asyncio.Event()
        queue = bot.plus.Queue()
        async def run():
            async with queue.slot(7,1):
                await release.wait()
        tasks = [asyncio.create_task(bot.tracked(chat,owner,run))
                 for chat,owner in [("-5",7),("-5",7),("-6",7),("-5",8)]]
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        await bot.cancel_transfers(self.msg)
        await asyncio.wait_for(asyncio.gather(*tasks[:2]),2)
        self.assertFalse(any(t.done() for t in tasks[2:]))
        release.set()
        await asyncio.gather(*tasks)
        self.assertFalse(queue.users)
        self.assertFalse(bot.transfers)
