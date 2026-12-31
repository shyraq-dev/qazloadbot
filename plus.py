"""One-off Telegram Stars purchases. UTC calendar months, durable charge ledger."""
import asyncio
import calendar
import re
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path

import aiosqlite
from aiogram import F
from aiogram.filters import Command
from aiogram.types import LabeledPrice
from aiogram.utils.keyboard import InlineKeyboardBuilder

PRICES = {1: 200, 3: 400, 6: 750, 9: 900, 12: 1200}
PREMIUM = {"1080", "1440", "2160", "4320"}
SLOTS = 6
TERMS = ("Бір реттік төлем. Автоматты жаңарту жоқ. Мерзім күнтізбелік аймен "
         "есептеледі. Қайта сатып алсаң, қалған мерзімге қосылады. "
         "Сапа түпнұсқаға байланысты. Үлкен файлдар бөліктермен келеді. "
         "Төлем мен қайтару сұрақтары үшін /paysupport пәрменін қолдан.")


async def init(path):
    async with aiosqlite.connect(path) as db:
        await db.executescript("""
        CREATE TABLE IF NOT EXISTS plus_orders(
            token TEXT PRIMARY KEY, owner INTEGER, months INTEGER, stars INTEGER, created INTEGER);
        CREATE TABLE IF NOT EXISTS plus_charges(
            charge TEXT PRIMARY KEY, token TEXT, paid INTEGER);
        CREATE INDEX IF NOT EXISTS plus_owner ON plus_orders(owner);
        CREATE INDEX IF NOT EXISTS plus_token ON plus_charges(token);
        CREATE TABLE IF NOT EXISTS plus_refunds(charge TEXT PRIMARY KEY);
        """)


def add_months(stamp, months):
    dt = datetime.fromtimestamp(stamp, timezone.utc)
    year, month = divmod(dt.year * 12 + dt.month - 1 + months, 12)
    month += 1
    return int(dt.replace(year=year, month=month,
                          day=min(dt.day, calendar.monthrange(year, month)[1])).timestamp())


async def expiry(path, owner):
    if not owner or not Path(path).exists():
        return 0
    async with aiosqlite.connect(path) as db:
        if not await db.execute_fetchall("SELECT 1 FROM sqlite_master WHERE name='plus_orders'"):
            return 0
        rows = await db.execute_fetchall("""
            SELECT c.paid,o.months FROM plus_charges c JOIN plus_orders o USING(token)
            LEFT JOIN plus_refunds r USING(charge)
            WHERE o.owner=? AND r.charge IS NULL ORDER BY c.paid,c.rowid""", (owner,))
    end = 0
    for paid, months in rows:
        end = add_months(max(end, paid), months)
    return end


async def active(path, owner):
    return await expiry(path, owner) > time.time()


async def order(path, owner, months):
    token = "plus-" + uuid.uuid4().hex
    async with aiosqlite.connect(path) as db:
        await db.execute("INSERT INTO plus_orders VALUES(?,?,?,?,?)",
                         (token, owner, months, PRICES[months], int(time.time())))
        await db.commit()
    return token


async def verify(path, owner, payment, paid=None):
    if payment.currency != "XTR":
        return False
    token = payment.invoice_payload
    async with aiosqlite.connect(path, timeout=3) as db:
        rows = await db.execute_fetchall(
            "SELECT months,created FROM plus_orders WHERE token=? AND owner=? AND stars=?",
            (token, owner, payment.total_amount))
        if not rows:
            return False
        months, created = rows[0]
        if paid is None:
            return (time.time() - created < 86400 and PRICES.get(months) == payment.total_amount
                    and not await db.execute_fetchall("SELECT 1 FROM plus_charges WHERE token=?", (token,)))
        charge = payment.telegram_payment_charge_id
        await db.execute("INSERT OR IGNORE INTO plus_charges VALUES(?,?,?)", (charge, token, paid))
        await db.commit()
        return bool(await db.execute_fetchall(
            "SELECT 1 FROM plus_charges WHERE charge=? AND token=?", (charge, token)))


def until(end):
    return datetime.fromtimestamp(end, timezone.utc).strftime("%d.%m.%Y %H:%M UTC")


def register(router, path):
    @router.message(Command("paysupport"))
    async def support(message):
        await message.answer("Төлем немесе қаражатты қайтару туралы @Shyraq_Dev тіркелгісіне жаз. "
                             "Төлем күні мен сомасын көрсет. Құпиясөзді не растау кодын жіберме.")

    @router.callback_query(F.data.startswith("plan:"))
    async def plan(cb):
        match = re.fullmatch(r"plan:(show|buy):(\d{1,2})", cb.data)
        if (not match or int(match[2]) not in PRICES or not cb.message
                or cb.message.chat.id != cb.from_user.id):
            return await cb.answer("Plus жазылымын боттың жеке чатынан таңда.", show_alert=True)
        await cb.answer()
        months = int(match[2])
        price = PRICES[months]
        if match[1] == "show":
            kb = InlineKeyboardBuilder()
            kb.button(text=f"Келісемін · {price} ⭐️", callback_data=f"plan:buy:{months}")
            end = await expiry(path(), cb.from_user.id)
            current = f"\nҚазіргі мерзім — {until(end)}" if end > time.time() else ""
            return await cb.message.answer(f"<b>Plus · {months} ай · {price} ⭐️</b>\n{TERMS}{current}",
                                           reply_markup=kb.as_markup())
        token = await order(path(), cb.from_user.id, months)
        await cb.bot.send_invoice(chat_id=cb.from_user.id, title=f"QazLoad Plus · {months} ай",
            description="Жоғары сапа, қатарынан 6 жүктеуге дейін және үлкен файлдарды бөліп жіберу.",
            payload=token, currency="XTR", provider_token="", start_parameter="plus",
            prices=[LabeledPrice(label=f"Plus · {months} ай", amount=price)])

    @router.pre_checkout_query()
    async def checkout(query):
        try:
            ok = await asyncio.wait_for(verify(path(), query.from_user.id, query), 6)
        except (TimeoutError, aiosqlite.Error):
            ok = False
        await query.answer(ok=ok, error_message=None if ok else "Шот жарамсыз. Жаңа шот аш.")

    @router.message(F.successful_payment)
    async def success(message):
        owner = message.from_user.id
        if not await verify(path(), owner, message.successful_payment, int(message.date.timestamp())):
            return await message.answer("Төлемді сәйкестендіру мүмкін болмады. /paysupport")
        end = await expiry(path(), owner)
        if end > time.time():
            await message.answer(f"✅ <b>QazLoad Plus</b> іске қосылды.\nМерзімі — {until(end)} дейін.")

    @router.message(F.refunded_payment)
    async def refund(message):
        async with aiosqlite.connect(path()) as db:
            await db.execute("INSERT OR IGNORE INTO plus_refunds VALUES(?)",
                             (message.refunded_payment.telegram_payment_charge_id,))
            await db.commit()


class Queue:
    def __init__(self):
        self.users = {}
        self.total = asyncio.Semaphore(SLOTS)

    @asynccontextmanager
    async def slot(self, owner, limit):
        state = self.users.setdefault(owner, [asyncio.Condition(), 0, 0])
        state[2] += 1
        cond = state[0]
        try:
            async with cond:
                await cond.wait_for(lambda: state[1] < limit)
                state[1] += 1
            try:
                async with self.total:
                    yield
            finally:
                async with cond:
                    state[1] -= 1
                    cond.notify_all()
        finally:
            state[2] -= 1
            if not state[2]:
                del self.users[owner]
