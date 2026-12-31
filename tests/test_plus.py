import asyncio
import os
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch
from aiogram import Router
os.environ.setdefault("BOT_TOKEN", "123:test")
import bot
import plus


class Plus(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        folder = self.enterContext(tempfile.TemporaryDirectory())
        self.db = folder + "/test.db"
        self.enterContext(patch.object(bot, "DB_PATH", self.db))
        await bot.init_db()
        self.router = Router()
        plus.register(self.router, lambda: self.db)

    async def test_purchase(self):
        cb = NS(data="plan:buy:3", from_user=NS(id=41), message=NS(chat=NS(id=41)),
                answer=AsyncMock(), bot=AsyncMock())
        await self.router.callback_query.handlers[0].callback(cb)
        invoice = cb.bot.send_invoice.await_args.kwargs
        self.assertEqual(invoice["currency"], "XTR")
        self.assertEqual([p.amount for p in invoice["prices"]], [400])
        q = NS(currency="XTR", invoice_payload=invoice["payload"], total_amount=400,
               telegram_payment_charge_id="a", from_user=cb.from_user, answer=AsyncMock())
        await self.router.pre_checkout_query.handlers[0].callback(q)
        q.answer.assert_awaited_once_with(ok=True, error_message=None)
        self.assertFalse(await plus.active(self.db, 41))
        self.assertFalse(await plus.verify(self.db, 42, q))
        q.total_amount = 200
        self.assertFalse(await plus.verify(self.db, 41, q))
        q.total_amount = 400
        q.currency = "USD"
        self.assertFalse(await plus.verify(self.db, 41, q))
        q.currency = "XTR"
        now = int(time.time())
        msg = NS(from_user=cb.from_user, date=NS(timestamp=lambda:now), successful_payment=q, answer=AsyncMock())
        await asyncio.gather(*(self.router.message.handlers[1].callback(msg) for _ in range(2)))
        end = plus.add_months(now, 3)
        self.assertEqual(await plus.expiry(self.db,41), end)
        self.assertFalse(await plus.verify(self.db,41,q))
        q.invoice_payload = await plus.order(self.db,41,3)
        q.telegram_payment_charge_id = "b"
        await plus.verify(self.db,41,q,now+1)
        self.assertEqual(await plus.expiry(self.db,41), plus.add_months(end,3))
        await self.router.message.handlers[2].callback(NS(refunded_payment=q))
        self.assertEqual(await plus.expiry(self.db,41), end)
        with patch("plus.time.time",return_value=end):
            self.assertFalse(await plus.active(self.db,41))

    async def test_queue(self):
        queue = plus.Queue()
        for limit in (2,6):
            peak = current = 0
            async def run():
                nonlocal peak,current
                async with queue.slot(12,limit):
                    current += 1
                    peak = max(peak,current)
                    await asyncio.sleep(.01)
                    current -= 1
            await asyncio.gather(*(run() for _ in range(8)))
            self.assertEqual(peak,limit)
            self.assertFalse(queue.users)

    async def test_locked(self):
        bot.PENDING_JOBS["job"] = ("41",41,"url")
        self.addCleanup(bot.PENDING_JOBS.clear)
        cb = NS(data="job|4320",message=NS(chat=NS(id=41)),from_user=NS(id=41),answer=AsyncMock())
        with patch.object(bot,"download_and_send",AsyncMock()) as fetch:
            await bot.process_quality(cb)
            fetch.assert_not_awaited()
            self.assertIn("job",bot.PENDING_JOBS)
        self.assertTrue(any(b.text.startswith("🔒") for row in bot.quality_keyboard("id").inline_keyboard for b in row))

    async def test_parts(self):
        path = Path(self.db).with_suffix(".mp4")
        data = bytes(range(250))*10
        path.write_bytes(data)
        received = []
        async def receive(chat_id,document,**kw):
            self.assertEqual(chat_id,"-55")
            received.append(b"".join([chunk async for chunk in document.read(None)]))
        with patch.object(bot,"bot",AsyncMock()) as client, patch.object(bot,"safe_edit_message",AsyncMock()), \
                patch.object(bot,"TELEGRAM_UPLOAD_THRESHOLD",1024), patch.object(bot,"telethon_client",None):
            client.send_document.side_effect=receive
            self.assertTrue(await bot.large_file("-55",5,path,len(data),True))
            self.assertEqual(list(map(len,received)),[1024,1024,452])
            self.assertEqual(b"".join(received),data)

    async def test_over_two_gib(self):
        path = Path(self.db).with_suffix(".bin")
        size = 2**31 + 1
        with path.open("wb") as stream:
            stream.seek(size-1)
            stream.write(b"x")
        with patch.object(bot,"bot",AsyncMock()) as client, patch.object(bot,"safe_edit_message",AsyncMock()), \
                patch.object(bot,"TELEGRAM_UPLOAD_THRESHOLD",45*1024**2), patch.object(bot,"PLUS_LIMIT",0):
            self.assertTrue(await bot.large_file("41",5,path,size,True))
            volumes = [call.kwargs["document"] for call in client.send_document.await_args_list]
            self.assertEqual(len(volumes),46)
            self.assertEqual(sum(v.length for v in volumes),size)
            self.assertTrue(volumes[-1].filename.endswith(".046"))
            self.assertEqual(b"".join([b async for b in volumes[-1].read(None)])[-1:],b"x")

    async def test_dispatch_payment(self):
        from aiogram.types import Update
        token = await plus.order(self.db, 41, 1)
        now = int(time.time())
        data = {"update_id":1,"message":{"message_id":5,"date":now,
            "chat":{"id":41,"type":"private"},"from":{"id":41,"first_name":"A","is_bot":False},
            "successful_payment":{"currency":"XTR","total_amount":200,"invoice_payload":token,
                "telegram_payment_charge_id":"example","provider_payment_charge_id":""}}}
        with patch.object(type(bot.bot.session),"make_request",AsyncMock(return_value=True)) as requests:
            await bot.dp.feed_update(bot.bot, Update.model_validate(data))
            self.assertTrue(await plus.active(self.db,41))
            self.assertTrue(requests.await_count)
