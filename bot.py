#!/usr/bin/env python3
"""
QazLoad Bot
"""

import asyncio
import plus
import parts
from sources import drive_link, drive_file, pin_link, pin_image, pin_file, btch, Unavailable
from fast_upload import upload
from platforms import post_candidate, send_post_image
from collections import OrderedDict
import threading
import logging
import os
import shutil
import tempfile
import html
import re
import uuid
import time
from pathlib import Path
from typing import Optional, Dict, List
from enum import Enum

from audio_import import file_link, import_zip
from platforms import handle_platform, personal_audio, music_key
from dotenv import load_dotenv

import aiosqlite
from yt_dlp import YoutubeDL, DownloadError
from yt_dlp.utils import DownloadCancelled
from aiogram import Bot, Dispatcher, Router
from aiogram.types import Message, CallbackQuery, FSInputFile, ErrorEvent
from aiogram.filters import Command
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.utils.keyboard import InlineKeyboardBuilder
from aiogram.client.default import DefaultBotProperties
from aiogram.exceptions import (
    TelegramNetworkError,
    TelegramForbiddenError,
    TelegramBadRequest,
    TelegramRetryAfter,
)

load_dotenv()

# ---------- Config ----------
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
logging.basicConfig(level=LOG_LEVEL, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

BOT_TOKEN = os.getenv("BOT_TOKEN") or ""
if not BOT_TOKEN:
    logger.critical("BOT_TOKEN анықталмаған — қызметті тоқтатамын.")
    raise SystemExit("BOT_TOKEN анықталмады. .env файлын тексер.")

TELETHON_API_ID = int(os.getenv("TELETHON_API_ID") or 0)
TELETHON_API_HASH = os.getenv("TELETHON_API_HASH") or ""
TELETHON_SESSION = os.getenv("TELETHON_SESSION") or "telethon/qazload.session"

DB_PATH = os.getenv("DB_PATH") or "data/qazload.db"
CONCURRENT_DOWNLOADS = int(os.getenv("CONCURRENT_DOWNLOADS") or 2)
MAX_LINKS_PER_MESSAGE = int(os.getenv("MAX_LINKS_PER_MESSAGE") or 5)

TELEGRAM_UPLOAD_THRESHOLD = int(os.getenv("TELEGRAM_UPLOAD_THRESHOLD") or os.getenv("BOTAPI_THRESHOLD") or 45 * 1024 * 1024)
TELETHON_LIMIT = min(int(os.getenv("TELETHON_THRESHOLD") or 2**31), 2**31)

URL_RE = re.compile(r"https?://[^\s'\"<>)\]]+", re.IGNORECASE)

# ---------- Quality Enum ----------
class Quality(str, Enum):
    P144 = "144"
    P240 = "240"
    P360 = "360"
    P480 = "480"
    P720 = "720"
    P1080 = "1080"
    P1440 = "1440"
    P2160 = "2160"
    P4320 = "4320"
    AUDIO = "audio"
    AUTO = "auto"
    PREVIEW = "preview"

QUALITY_OPTIONS = [q.value for q in Quality]

# ---------- App setup ----------
storage = MemoryStorage()
bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode="HTML"))
dp = Dispatcher(storage=storage)
router = Router()
dp.include_router(router)

queue = plus.Queue()
telethon_client = None
PENDING_JOBS: Dict[str, tuple[str, int, str] | tuple[str, int, str, Optional[str]]] = {}
pending_jobs_lock = asyncio.Lock()

# ---------- Config Validation ----------
def validate_config():
    if not BOT_TOKEN:
        raise ValueError("BOT_TOKEN жоқ")
    if min(MAX_LINKS_PER_MESSAGE, CONCURRENT_DOWNLOADS) < 1:
        raise ValueError("Сілтемелер мен қатар жүктеу саны оң болуы керек")
    if TELEGRAM_UPLOAD_THRESHOLD < 1024:
        raise ValueError(f"TELEGRAM_UPLOAD_THRESHOLD тым кіші: {TELEGRAM_UPLOAD_THRESHOLD}")
    if TELETHON_API_ID and not TELETHON_API_HASH:
        logger.warning("TELETHON_API_ID бар, бірақ TELETHON_API_HASH жоқ!")
    logger.info(f"✅ Config: THRESHOLD={human_size(TELEGRAM_UPLOAD_THRESHOLD)}, CONCURRENT={CONCURRENT_DOWNLOADS}")

# ---------- DB helpers ----------
async def init_db():
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    await plus.init(DB_PATH)
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS downloads (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id TEXT,
                url TEXT,
                filename TEXT,
                size INTEGER,
                created_at DATETIME DEFAULT CURRENT_TIMESTAMP
            )
        """)
        await db.commit()

        try:
            async with db.execute("PRAGMA table_info(downloads)") as cursor:
                columns = await cursor.fetchall()
                column_names = [col[1] for col in columns]

            if 'user_id' not in column_names:
                logger.info("🔧 DB Migration v2: user_id бағанын қосу...")
                await db.execute("ALTER TABLE downloads ADD COLUMN user_id TEXT")
                await db.commit()
                logger.info("✅ Migration v2 сәтті: user_id қосылды")
            else:
                logger.debug("✅ DB схемасы жаңа нұсқада (user_id бар)")
        except Exception as e:
            logger.exception("❌ Migration қатесі: %s", e)

    logger.info("✅ Database дайын: %s", DB_PATH)

async def save_download_record(chat_id: str, user_id: str, url: str, filename: str, size: int):
    try:
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                "INSERT INTO downloads (chat_id, user_id, url, filename, size) VALUES (?, ?, ?, ?, ?)",
                (chat_id, user_id, url, filename, size),
            )
            await db.commit()
        logger.debug("DB: %s сақталды (%s)", filename, human_size(size))
    except Exception as e:
        logger.exception("DB сақтау қатесі: %s - %s", url, e)

# ---------- Utilities ----------
def find_links(text: str) -> List[str]:
    if not text:
        return []
    raw = URL_RE.findall(text)
    cleaned = []
    for u in raw:
        u = u.rstrip(".,;:!?'\")]}")
        if u and len(u) > 10:
            cleaned.append(u)
    return list(dict.fromkeys(cleaned))

def human_size(num_bytes: int) -> str:
    num = float(num_bytes)
    for unit in ["B", "KB", "MB", "GB", "TB"]:
        if num < 1024:
            return f"{num:.2f} {unit}"
        num /= 1024
    return f"{num:.2f} PB"

def make_progress_bar(percent: float, length: int = 12) -> str:
    filled = max(0, min(length, int(length * percent / 100)))
    return "▰" * filled + "▱" * (length - filled)

class Transfer:
    def __init__(self, chat, owner):
        self.chat = str(chat)
        self.owner = owner
        self.token = uuid.uuid4().hex
        self.task = None
        self.message_id = None
        self.stopping = False
        self.finished = False
        self.lock = asyncio.Lock()
        builder = InlineKeyboardBuilder()
        builder.button(text="⏹ Тоқтату", callback_data="stop:" + self.token)
        self.markup = builder.as_markup()

    async def attach(self, message_id, text):
        self.message_id = message_id
        await self.update(text)

    async def update(self, text):
        async with self.lock:
            if not self.stopping and not self.finished:
                await _edit_message(self.chat, self.message_id, text, reply_markup=self.markup)

    def stop(self):
        if self.stopping or self.finished or self.task.done():
            return False
        self.stopping = True
        self.task.cancel()
        return True


transfers = {}


def current_transfer():
    task = asyncio.current_task()
    return next((job for job in transfers.values() if job.task is task), None)


async def tracked(chat, owner, work, message_id=None):
    job = Transfer(chat, owner)

    async def run():
        if message_id is not None:
            await job.attach(message_id, "⏳ Сұрау қабылданды. Жүктеу кезегін күтіп тұр…")
        return await work()

    transfers[job.token] = job
    job.task = asyncio.create_task(run())
    try:
        return await job.task
    except asyncio.CancelledError:
        if not job.stopping or asyncio.current_task().cancelling():
            raise
        if job.message_id is not None:
            async with job.lock:
                await _edit_message(job.chat, job.message_id, "⏹ Жүктеу тоқтатылды.", reply_markup=None)
    finally:
        job.finished = True
        transfers.pop(job.token, None)


@router.callback_query(lambda q: (q.data or "").startswith("stop:"))
async def stop_transfer(callback: CallbackQuery):
    job = transfers.get(callback.data[5:])
    msg = callback.message
    if not job or not msg or (job.chat, job.message_id) != (str(msg.chat.id), msg.message_id):
        return await callback.answer("Бұл тапсырма аяқталған.")
    if callback.from_user.id != job.owner:
        return await callback.answer("Жүктеуді тек сұрау жіберген адам тоқтата алады.", show_alert=True)
    await callback.answer("Тоқтатылып жатыр…" if job.stop() else "Тапсырма тоқтатылған немесе аяқталған.")


@router.message(Command("cancel"))
async def cancel_transfers(message: Message):
    if not message.from_user or message.sender_chat:
        return
    chat = str(message.chat.id)
    count = sum(job.stop() for job in list(transfers.values())
                if job.chat == chat and job.owner == message.from_user.id)
    await safe_send_message(chat, f"⏹ Тоқтатылып жатқан жүктеу саны — {count}."
                            if count else "Осы чатта белсенді жүктеуің жоқ.")


def make_progress_hook(chat_id: str, msg_id: int, loop: asyncio.AbstractEventLoop):
    job = current_transfer()
    last_text = {"value": ""}
    last_update = {"time": time.time()}

    async def _edit(text: str):
        try:
            if job:
                return await job.update(text)
            await bot.edit_message_text(chat_id=chat_id, message_id=msg_id, text=text)
        except TelegramBadRequest as e:
            if "message is not modified" not in str(e).lower():
                logger.debug("Progress edit қатесі: %s", e)
        except TelegramForbiddenError:
            logger.warning("User blocked bot: %s", chat_id)
        except Exception as e:
            logger.debug("Progress edit қатесі: %s", e)

    def hook(d):
        status = d.get("status")
        if status == "finished":
            logger.info("Бөлік дайын: %.2f с", d.get("elapsed") or 0)
            return
        if status != "downloading":
            return

        current_time = time.time()
        if current_time - last_update["time"] < 3:
            return
        last_update["time"] = current_time

        downloaded = d.get("downloaded_bytes") or 0
        total = d.get("total_bytes") or d.get("total_bytes_estimate") or 0
        speed = d.get("speed") or 0
        eta = d.get("eta") or 0
        percent = (downloaded / total * 100) if total else 0.0

        bar = make_progress_bar(percent)
        txt = (f"🔽 <b>Жүктеліп жатыр:</b> {percent:.1f}%\n{bar}\n"
               f"{human_size(int(downloaded))} / {human_size(int(total))}\n"
               f"⚡ {human_size(int(speed))}/s | ⏱ {int(eta)}s қалды")

        if txt != last_text["value"]:
            last_text["value"] = txt
            try:
                asyncio.run_coroutine_threadsafe(_edit(txt), loop)
            except Exception as e:
                logger.debug("asyncio.run_coroutine_threadsafe қатесі: %s", e)

    return hook

# ---------- Safe Message Send ----------
async def safe_send_message(chat_id: str, text: str, **kwargs):
    try:
        return await bot.send_message(chat_id=chat_id, text=text, **kwargs)
    except TelegramForbiddenError:
        logger.warning("⚠️ User blocked bot: %s", chat_id)
        return None
    except TelegramBadRequest as e:
        logger.error("❌ Bad request: %s - %s", chat_id, e)
        return None
    except TelegramRetryAfter as e:
        logger.warning("⏳ Rate limit: waiting %s seconds", e.retry_after)
        await asyncio.sleep(e.retry_after)
        return await safe_send_message(chat_id, text, **kwargs)
    except Exception as e:
        logger.exception("❌ Send message error: %s", e)
        return None

async def transfer_progress(chat, message_id, text):
    job = current_transfer()
    if job:
        return await job.update(text)
    return await safe_edit_message(chat, message_id, text)


async def safe_edit_message(chat_id: str, message_id: int, text: str, **kwargs):
    job = current_transfer()
    if job and job.message_id == message_id and job.chat == str(chat_id):
        async with job.lock:
            job.finished = True
            kwargs.setdefault("reply_markup", None)
            return await _edit_message(chat_id, message_id, text, **kwargs)
    return await _edit_message(chat_id, message_id, text, **kwargs)


async def _edit_message(chat_id, message_id, text, **kwargs):
    try:
        return await bot.edit_message_text(chat_id=chat_id, message_id=message_id, text=text, **kwargs)
    except TelegramForbiddenError:
        logger.warning("⚠️ User blocked bot: %s", chat_id)
        return None
    except TelegramBadRequest as e:
        if "message is not modified" not in str(e).lower():
            logger.debug("Edit message error: %s", e)
        return None
    except TelegramRetryAfter as e:
        logger.warning("⏳ Rate limit: waiting %s seconds", e.retry_after)
        await asyncio.sleep(e.retry_after)
        return await _edit_message(chat_id, message_id, text, **kwargs)
    except Exception as e:
        logger.debug("Edit message error: %s", e)
        return None

# ---------- Keyboard ----------
def quality_keyboard(prefix: str, url="", paid=False):
    builder = InlineKeyboardBuilder()
    for q in QUALITY_OPTIONS:
        display = q + "p" if q.isdigit() else {"audio": "Дыбыс", "auto": "Үздік", "preview": "Мұқаба"}[q]
        if q in plus.PREMIUM and not paid:
            display = "🔒 " + display
        builder.button(text=display, callback_data=f"{prefix}|{q}")
    if post_candidate(url):
        builder.button(text="🖼 Сурет", callback_data=f"{prefix}|photo")
    builder.button(text="Бас тарту", callback_data=f"{prefix}|cancel")
    builder.adjust(3)
    return builder.as_markup()

# ---------- YT-DLP helpers ----------
def build_ydl_opts(outtmpl: str, choice: str, cookies: Optional[str], progress_hook=None):
    common = {
        "outtmpl": outtmpl,
        "noplaylist": True,
        "concurrent_fragment_downloads": 4,
        "quiet": True,
        "no_warnings": True,
        "progress_hooks": [progress_hook] if progress_hook else [],
        "progress_interval": 0.5,
        "noprogress": True,
        "writesubtitles": False,
        "writethumbnail": False,
        "merge_output_format": "mp4",
        "rm_cachedir": True,
        "socket_timeout": 30,
        "retries": 3,
    }

    if cookies:
        common["cookiefile"] = cookies

    if choice == Quality.PREVIEW.value:
        opts = {**common, "skip_download": True, "writethumbnail": True}
        return opts

    if choice == Quality.AUDIO.value:
        opts = {
            **common,
            "format": "bestaudio/best",
            "postprocessors": [
                {
                    "key": "FFmpegExtractAudio",
                    "preferredcodec": "mp3",
                    "preferredquality": "192",
                },
            ],
        }
        return opts

    if choice == Quality.AUTO.value:
        opts = {
            **common,
            "format": "bestvideo[ext=mp4]+bestaudio[ext=m4a]/bestvideo+bestaudio/best",
            "merge_output_format": "mp4",
        }
        return opts

    if choice.isdigit():
        height = int(choice)
        opts = {
            **common,
            "format": f"best[height={height}][ext=mp4][vcodec!=none][acodec!=none]/bestvideo[height<={height}][ext=mp4]+bestaudio[ext=m4a]/bestvideo[height<={height}]+bestaudio/best[height<={height}]",
            "merge_output_format": "mp4",
        }
        return opts

    logger.warning("Белгісіз сапа таңдауы: %s, auto қолданамын", choice)
    return {**common, "format": "best", "merge_output_format": "mp4"}

async def run_ydl_in_thread(opts: dict, url: str):
    stop = threading.Event()

    def check_stop(_):
        if stop.is_set():
            raise DownloadCancelled()

    options = dict(opts)
    for name in ("progress_hooks", "postprocessor_hooks"):
        options[name] = [check_stop, *opts.get(name, [])]

    def _run():
        check_stop(None)
        with YoutubeDL(options) as ydl:
            return ydl.extract_info(url, download=True)

    # Executor futures survive asyncio.run cancelling all tasks at shutdown.
    worker = asyncio.get_running_loop().run_in_executor(None, _run)
    try:
        return await asyncio.shield(worker)
    except asyncio.CancelledError:
        stop.set()
        # Keep the temporary directory alive until the last write finishes.
        while not worker.done():
            try:
                await asyncio.shield(worker)
            except asyncio.CancelledError:
                continue
            except Exception:
                break
        if not worker.cancelled():
            worker.exception()  # Retrieve a concurrent error without masking cancellation.
        raise


# ---------- Telethon ----------
telethon_reason = "Байланыс әлі тексерілмеді."
UPLOAD_WORKERS = max(1, min(8, int(os.getenv("TELETHON_WORKERS") or 4)))


async def init_telethon():
    global telethon_client, telethon_reason
    if not TELETHON_API_ID or not TELETHON_API_HASH:
        telethon_reason = "TELETHON_API_ID немесе TELETHON_API_HASH көрсетілмеген."
        logger.warning("⚠️ Telethon параметрлері жоқ — үлкен файлдар жіберілмейді.")
        return

    try:
        from telethon import TelegramClient
    except ImportError as exc:
        telethon_reason = "Telethon кітапханасы жүктелмеді."
        logger.warning("Telethon қолжетімсіз (%s). Үлкен файлдарды жіберу өшірілді.", exc)
        return

    try:
        Path(TELETHON_SESSION).parent.mkdir(parents=True, exist_ok=True)
        telethon_client = TelegramClient(TELETHON_SESSION, TELETHON_API_ID, TELETHON_API_HASH)
        await telethon_client.connect()
        if not await telethon_client.is_user_authorized():
            await telethon_client.disconnect()
            telethon_client = None
            telethon_reason = "Telethon сеансы расталмаған. TELETHON_SESSION жолын тексер."
            logger.warning("Telethon сеансы расталмаған")
            return
        from telethon.crypto import aes
        logger.info("cryptg=%s, workers=%d", bool(getattr(aes, "cryptg", None)), UPLOAD_WORKERS)
        me = await telethon_client.get_me()
        logger.info("✅ Telethon іске қосылды: @%s", me.username or me.id)
    except Exception as e:
        telethon_reason = "Telethon қосылмады. Журналды тексер."
        logger.exception("❌ Telethon іске қосылу қатесі: %s", e)
        telethon_client = None

async def close_telethon():
    global telethon_client
    if telethon_client:
        try:
            await telethon_client.disconnect()
            logger.info("✅ Telethon тоқтатылды.")
        except Exception as e:
            logger.exception("❌ Telethon тоқтату қатесі: %s", e)

async def send_file_telethon(chat_id: int, file_path: Path, caption: Optional[str] = None):
    if not telethon_client:
        raise RuntimeError("Telethon клиенті іске қосылмаған.")

    try:
        file_size = file_path.stat().st_size

        if file_size > 2 * 1024 * 1024 * 1024:
            raise ValueError(f"Файл тым үлкен: {human_size(file_size)} (max 2GB)")

        logger.info("📤 Telethon upload: %s (%s) -> chat %s", file_path.name, human_size(file_size), chat_id)

        from telethon.utils import get_attributes
        attributes, mime_type = get_attributes(str(file_path), supports_streaming=True)
        handle = await upload(telethon_client, file_path, UPLOAD_WORKERS)
        kwargs = {
            "attributes": attributes,
            "mime_type": mime_type,
            "entity": chat_id,
            "file": handle,
            "caption": caption or f"📥 {file_path.name}\n@QazLoadBot",
            "force_document": False,
            "parse_mode": None,
            "supports_streaming": True,
        }

        await telethon_client.send_file(**kwargs)
        logger.info("✅ Telethon жіберілді: %s -> chat %s", file_path.name, chat_id)

    except Exception as e:
        logger.exception("❌ Telethon жіберу қатесі: %s", e)
        raise

# ---------- Core functions ----------
# Short-lived, private, exact-link Telegram reuse. No cross-user sharing.
_recent_files = OrderedDict()


async def download_and_send_pin(chat, msg, src, choice):
    if choice == "audio":
        await safe_edit_message(chat, msg, "Бұл Pinterest бейнесінің дыбысын бөлек алу мүмкін болмады.")
        return
    await bot.send_video(chat_id=chat, video=src, request_timeout=UPLOAD_TIMEOUT)
    await safe_edit_message(chat, msg, "✅ Pinterest бейнесі қолжетімді сапада жіберілді.")


async def download_and_send(chat_id: str, status_msg_id: int, url: str, choice: str, user_id: Optional[int] = None, cookies: Optional[str] = None):
    chat_id_str = str(chat_id)
    loop = asyncio.get_running_loop()

    started = time.monotonic()
    paid = await plus.active(DB_PATH, user_id)
    if not paid and choice in plus.PREMIUM:
        await safe_edit_message(chat_id_str, status_msg_id, "Бұл сапаға Plus керек. /start")
        return
    if not paid and choice == "auto":
        choice = "720"
    if choice == "photo":
        async with queue.slot(user_id, plus.SLOTS if paid else CONCURRENT_DOWNLOADS):
            try:
                ok = await send_post_image(bot, chat_id_str, url)
                text = "✅ Сурет жіберілді." if ok else "Ашық сурет табылмады. Жазбаның толық сілтемесін жібер."
            except Exception:
                logger.exception("Сурет жіберу қатесі")
                text = "Суретті алу немесе жіберу мүмкін болмады."
            await safe_edit_message(chat_id_str, status_msg_id, text)
        return
    key = (chat_id_str, user_id, url, choice) if (
        user_id and str(user_id) == chat_id_str and not cookies and choice != "preview"
    ) else None
    while _recent_files and next(iter(_recent_files.values()))[0] <= started:
        _recent_files.popitem(last=False)
    if key in _recent_files:
        _, file_id, name, size = _recent_files[key]
        async with queue.slot(user_id, plus.SLOTS if paid else CONCURRENT_DOWNLOADS):
            result = await send_via_bot_api(chat_id_str, status_msg_id, Path(name), size, reuse=file_id)
        if result is False:
            return
        if result is True:
            await save_download_record(chat_id_str, str(user_id), url, name, size)
            return

    async with queue.slot(user_id, plus.SLOTS if paid else CONCURRENT_DOWNLOADS):
        acquired = time.monotonic()
        logger.info("Сұрау %s, кезекте %.2f с", status_msg_id, acquired - started)
        tmpdir = Path(tempfile.mkdtemp(prefix="qazload_"))
        logger.info("📁 Temp dir: %s", tmpdir)

        try:
            outtmpl = str(tmpdir / "%(title).200s.%(ext)s")
            hook = make_progress_hook(chat_id_str, status_msg_id, loop)
            ydl_opts = build_ydl_opts(outtmpl, choice=choice, cookies=cookies, progress_hook=hook)

            try:
                logger.info("🔽 Жүктеу басталды: %s (сапа: %s, user: %s)", url, choice, user_id)
                info = await run_ydl_in_thread(ydl_opts, url)
            except DownloadError as e:
                if pin_link(url):
                    media = await btch(url)
                    if media:
                        kind, src = media
                        if kind == "image" or choice == "preview":
                            if kind == "image":
                                await bot.send_photo(chat_id=chat_id_str, photo=src)
                                await safe_edit_message(chat_id_str, status_msg_id, "✅ Сурет жіберілді.")
                                return
                        else:
                            await download_and_send_pin(chat_id_str, status_msg_id, src, choice)
                            return
                err = html.escape(str(e))
                logger.error("❌ YT-DLP DownloadError: %s - %s", url, e)
                await safe_edit_message(
                    chat_id_str,
                    status_msg_id,
                    f"❌ Жүктеу қатесі:\n<code>{err}</code>\n\nСілтемені тексер немесе басқа сапа таңда."
                )
                return
            except Exception as e:
                logger.exception("❌ YT-DLP жалпы қате: %s", url)
                err = html.escape(str(e))
                await safe_edit_message(
                    chat_id_str,
                    status_msg_id,
                    f"❌ Жүктеу қатесі:\n<code>{err}</code>"
                )
                return

            if choice == Quality.PREVIEW.value:
                await handle_preview(tmpdir, chat_id_str, status_msg_id, url, info)
                return

            files = [f for f in tmpdir.iterdir() if f.is_file()]
            if not files:
                logger.warning("❌ Файл табылмады: %s", tmpdir)
                await safe_edit_message(
                    chat_id_str,
                    status_msg_id,
                    "❌ Файл табылмады. Қайта көріңіз."
                )
                return

            file_path = select_best_file(files, choice)
            size = file_path.stat().st_size
            logger.info("Сұрау %s, жүктеу және өңдеу %.2f с (%s)", status_msg_id, time.monotonic() - acquired, human_size(size))

            if current_transfer():
                await transfer_progress(chat_id_str, status_msg_id, "📤 Файл жіберіліп жатыр…")
            if size > TELEGRAM_UPLOAD_THRESHOLD:
                sent = await large_file(chat_id_str, status_msg_id, file_path, size, paid)
            else:
                sent = await send_via_bot_api(chat_id_str, status_msg_id, file_path, size, cache_key=key)
            if sent:
                await save_download_record(chat_id_str, str(user_id or "unknown"), url, file_path.name, size)

        except Exception as e:
            logger.exception("❌ download_and_send жалпы қате: %s", e)
            await safe_edit_message(
                chat_id_str,
                status_msg_id,
                f"❌ Қате орын алды:\n<code>{html.escape(str(e))}</code>"
            )
        finally:
            try:
                shutil.rmtree(tmpdir, ignore_errors=False)
                logger.debug("🗑 Temp dir тазаланды: %s", tmpdir)
            except Exception as e:
                logger.warning("⚠️ Temp dir тазалау қатесі: %s - %s", tmpdir, e)

async def handle_preview(tmpdir: Path, chat_id_str: str, status_msg_id: int, url: str, info: dict):
    thumbs = [f for f in tmpdir.iterdir() if f.suffix.lower() in ('.jpg', '.jpeg', '.png', '.webp', '.gif')]

    if not thumbs:
        thumbnail_url = (info or {}).get("thumbnail")
        if thumbnail_url:
            logger.info("🖼 Thumbnail URL табылды: %s", thumbnail_url)
            try:
                thumb_opts = {
                    "outtmpl": str(tmpdir / "%(id)s.%(ext)s"),
                    "writethumbnail": True,
                    "skip_download": True,
                    "quiet": True,
                }
                await run_ydl_in_thread(thumb_opts, url)
                thumbs = [f for f in tmpdir.iterdir() if f.suffix.lower() in ('.jpg', '.jpeg', '.png', '.webp', '.gif')]
            except Exception as e:
                logger.exception("❌ Thumbnail жүктеу қатесі: %s", e)

    if thumbs:
        thumb = max(thumbs, key=lambda f: f.stat().st_size)
        logger.info("✅ Thumbnail табылды: %s", thumb.name)
        await transfer_progress(chat_id_str, status_msg_id, "🖼 Thumbnail дайын, жіберілуде...")

        try:
            fobj = FSInputFile(str(thumb), filename=thumb.name)
            sent = await bot.send_photo(
                chat_id=chat_id_str,
                photo=fobj,
                caption=f"🖼 {html.escape(thumb.name)}\nThumbnail — @QazLoadBot"
            )
            if sent:
                await safe_edit_message(chat_id_str, status_msg_id, "✅ Thumbnail жіберілді.")
        except TelegramForbiddenError:
            logger.warning("⚠️ User blocked bot during thumbnail send: %s", chat_id_str)
        except Exception as e:
            logger.exception("❌ Telegram-ға thumbnail жіберу қатесі: %s", e)
            await safe_edit_message(
                chat_id_str,
                status_msg_id,
                f"❌ Thumbnail жіберу қатесі:\n<code>{html.escape(str(e))}</code>"
            )
    else:
        logger.warning("❌ Thumbnail файл табылмады")
        await safe_edit_message(chat_id_str, status_msg_id, "❌ Thumbnail табылмады немесе қол жетімді емес.")

def select_best_file(files: List[Path], choice: str) -> Path:
    video_exts = ('.mp4', '.mkv', '.webm', '.mov', '.avi', '.flv')
    audio_exts = ('.mp3', '.m4a', '.wav', '.flac', '.ogg', '.aac')

    video_files = [f for f in files if f.suffix.lower() in video_exts]
    audio_files = [f for f in files if f.suffix.lower() in audio_exts]
    other_files = [f for f in files if f not in video_files + audio_files]

    if choice == Quality.AUDIO.value:
        if audio_files:
            return max(audio_files, key=lambda f: f.stat().st_size)
        elif other_files:
            return max(other_files, key=lambda f: f.stat().st_size)
        elif video_files:
            return max(video_files, key=lambda f: f.stat().st_size)

    mp4_files = [f for f in video_files if f.suffix.lower() == '.mp4']
    if mp4_files:
        return max(mp4_files, key=lambda f: f.stat().st_size)
    elif video_files:
        return max(video_files, key=lambda f: f.stat().st_size)
    elif audio_files:
        return max(audio_files, key=lambda f: f.stat().st_size)
    elif other_files:
        return max(other_files, key=lambda f: f.stat().st_size)

    return max(files, key=lambda f: f.stat().st_size)

UPLOAD_TIMEOUT = max(1, int(os.getenv("BOT_UPLOAD_TIMEOUT") or 600))


async def send_via_bot_api(chat_id_str: str, status_msg_id: int, file_path: Path, size: int, *, cache_key=None, reuse=None, drive_document_fallback=False):
    started = time.monotonic()
    try:
        fobj = reuse or FSInputFile(str(file_path), filename=file_path.name, chunk_size=262144)
        ext = file_path.suffix.lower()
        caption_text = f"📥 <b>{html.escape(file_path.name)}</b>\n{human_size(size)} — @QazLoadBot"

        sent = None
        if ext in ('.mp4', '.mkv', '.webm', '.mov', '.avi', '.flv'):
            try:
                sent = await bot.send_video(chat_id=chat_id_str, video=fobj, caption=caption_text, request_timeout=UPLOAD_TIMEOUT, supports_streaming=True)
            except TelegramBadRequest:
                if not drive_document_fallback or reuse:
                    raise
                await transfer_progress(chat_id_str, status_msg_id,
                                        "Telegram бейнені қабылдамады. Файл ретінде жіберіп жатырмын…")
                sent = await bot.send_document(chat_id=chat_id_str, document=FSInputFile(file_path),
                                               caption=caption_text, request_timeout=UPLOAD_TIMEOUT)
        elif ext in ('.mp3', '.m4a', '.wav', '.flac', '.ogg', '.aac'):
            sent = await bot.send_audio(chat_id=chat_id_str, audio=fobj, caption=caption_text, request_timeout=UPLOAD_TIMEOUT)
        elif ext in ('.jpg', '.jpeg', '.png', '.webp'):
            sent = await bot.send_photo(chat_id=chat_id_str, photo=fobj, caption=caption_text, request_timeout=UPLOAD_TIMEOUT)
        else:
            sent = await bot.send_document(chat_id=chat_id_str, document=fobj, caption=caption_text, request_timeout=UPLOAD_TIMEOUT)
    except TelegramBadRequest:
        if reuse:
            return None
        logger.exception("Telegram файлды қабылдамады")
        await safe_edit_message(chat_id_str, status_msg_id, "Telegram файлды қабылдамады.")
        return False
    except (TelegramNetworkError, TimeoutError, ConnectionError) as exc:
        # Delivery may already have succeeded. Don't send a duplicate.
        logger.warning("Telegram upload unconfirmed (%d bytes, timeout=%ds): %s",
                       size, UPLOAD_TIMEOUT, exc)
        await safe_edit_message(
            chat_id_str, status_msg_id,
            "Telegram файлдың жеткенін растамады. Чатты тексер. "
            "Файл келмесе, байланыс тұрақтанғанда сілтемені қайта жібер."
        )
        return False
    except Exception:
        logger.exception("Файл жіберілмеді")
        await safe_edit_message(chat_id_str, status_msg_id, "Файл жіберілмеді. Сапасын төмендетіп көр.")
        return False
    if sent:
        logger.info("Сұрау %s, Telegram %.2f с, file_id=%s", status_msg_id,
                    time.monotonic() - started, bool(reuse))
        if cache_key and isinstance(sent, Message):
            media = sent.video or sent.audio or sent.document
            if media:
                _recent_files[cache_key] = (time.monotonic() + 900, media.file_id, file_path.name, size)
                _recent_files.move_to_end(cache_key)
                if len(_recent_files) > 128:
                    _recent_files.popitem(last=False)
        await safe_edit_message(chat_id_str, status_msg_id, "✅ Файл жіберілді.")
    return bool(sent)


async def send_via_telethon(chat_id_str, status_msg_id, file_path, size):
    if size > TELETHON_LIMIT:
        msg = f"Файл {human_size(TELETHON_LIMIT)} шегінен асады. Төменірек сапаны таңда."
    elif not telethon_client:
        msg = f"Файл көлемі {human_size(TELEGRAM_UPLOAD_THRESHOLD)} шегінен асты. Төменірек сапаны таңда."
    else:
        try:
            chat_id = int(chat_id_str)
            if chat_id > 0:
                # A user session would start a different private conversation.
                me = await telethon_client.get_me()
                if not me.bot or me.id != bot.id:
                    await safe_edit_message(chat_id_str, status_msg_id,
                        "Бұл файлды осы диалогқа жіберу үшін төменірек сапаны таңда.")
                    return False
            await transfer_progress(chat_id_str, status_msg_id, "Файл осы чатқа жіберіліп жатыр…")
            await send_file_telethon(chat_id, file_path)
        except Exception:
            logger.exception("Telethon арқылы файл жіберілмеді")
            msg = "Файлды осы чатқа жіберу мүмкін болмады."
        else:
            await safe_edit_message(chat_id_str, status_msg_id, "✅ Файл осы чатқа жіберілді.")
            return True
    await safe_edit_message(chat_id_str, status_msg_id, msg)
    return False


PLUS_LIMIT = int(os.getenv("PLUS_MAX_BYTES") or 0)


def source_limit(paid):
    if paid:
        available = shutil.disk_usage(tempfile.gettempdir()).free
        return min(PLUS_LIMIT, available) if PLUS_LIMIT > 0 else available
    return TELETHON_LIMIT if telethon_client else TELEGRAM_UPLOAD_THRESHOLD


async def large_file(chat, status, path, size, paid):
    if paid:
        if PLUS_LIMIT > 0 and size > PLUS_LIMIT:
            await safe_edit_message(chat, status, f"Файл Plus шегінен асады ({human_size(PLUS_LIMIT)}).")
            return False
        if not telethon_client or size > TELETHON_LIMIT or int(chat) > 0:
            return await parts.send(bot, safe_edit_message, chat, status, path, size,
                                    min(TELEGRAM_UPLOAD_THRESHOLD, 45 * 1024**2), UPLOAD_TIMEOUT)
    return await send_via_telethon(chat, status, path, size)


PLUS_TEXT = (
    "🚀 <b>QazLoad Plus</b> · Ақылы жазылым\n\n"
    "🎬 <b>Жоғары сапа</b>\n1080p · Full HD\n1440p · 2K / QHD\n"
    "2160p · 4K UHD\n4320p · 8K UHD\n"
    "<i>Қолжетімді сапа түпнұсқаға байланысты.</i>\n\n"
    "⚡ Бір уақытта <b>6 файлға дейін</b> жүктеу\n"
    "📦 <b>2 ГБ-тан үлкен файлдар</b> бөліктермен жіберіледі. "
    "Барлығын сақтап, .001 файлынан бастап біріктір.\n\n"
    "<b>Мерзімді таңда</b>\n<blockquote>"
    + "\n".join(f"{months} ай — {price} ⭐️" for months, price in plus.PRICES.items())
    + "</blockquote>\nБір реттік төлем. Автоматты жаңарту жоқ.\nКөмек — /paysupport"
)


def info_page(page):
    buttons = InlineKeyboardBuilder()
    if page == "start":
        text = (
            "👋 <b>Сәлем! Мен QazLoad ботымын.</b>\n\n"
            "Жүктегің келген бейненің, жазбаның немесе файлдың сілтемесін осы чатқа жібер.\n\n"
            "<blockquote>Бейне үшін сапаны таңда. Суретті жазбаларды өзім анықтап, "
            "суреттерін бірден жіберемін.</blockquote>\n"
            f"Бір хабарламаға тегін жоспарда <b>{MAX_LINKS_PER_MESSAGE} сілтемеге дейін</b>, Plus-та <b>{max(MAX_LINKS_PER_MESSAGE, plus.SLOTS)} сілтемеге дейін</b> қоса аласың.\n\n"
            "Қолдайтын платформалар мен жүктеу тәсілдерін /help арқылы көр."
        )
    elif page == "help":
        large = (f"Telethon арқылы <b>{human_size(TELETHON_LIMIT)}</b> дейін жіберуге болады. "
                 "Тіркелгінің осы чатқа файл жіберуге рұқсаты болуы керек."
                 if telethon_client else "Telethon өшірулі. Plus үлкен файлдарды бөліктермен жібереді.")
        text = (
            "📖 <b>QazLoad нұсқаулығы</b>\n\n"
            "<b>Бейне мен сурет</b>\n"
            "YouTube, Instagram, TikTok, VK немесе Pinterest сілтемесін жібер. "
            "Threads жазбасынан мәтін, суреттер мен бейнелерді аламын. "
            "Google Drive файлы сілтеме арқылы ашылуы керек.\n\n"
            "<blockquote><b>Үздік</b> — жоспарыңдағы қолжетімді ең жоғары сапа\n"
            "<b>Дыбыс</b> — MP3\n<b>Мұқаба</b> — бейненің мұқабасы</blockquote>\n"
            "Сапа таңдау мәзірінде тегін — <b>144p–720p</b>, Plus — <b>4320p дейін</b>. Таңдау түпнұсқаға байланысты.\n\n"
            "⏹ <b>Тоқтату</b> — бір жүктеуді тоқтатады. /cancel осы чаттағы өзің бастаған барлық жүктеуді тоқтатады.\n\n"
            "<b>Жүктеу шектері</b>\n"
            f"Тегін жоспарда бір хабарламадағы шек — <b>{MAX_LINKS_PER_MESSAGE} сілтеме</b>. "
            f"Бір адам бір уақытта <b>{CONCURRENT_DOWNLOADS} файлға дейін</b> "
            "жүктей алады. Plus-та бір уақытта 6 файлға дейін жүктей аласың. Қалғандары кезек күтеді.\n"
            f"Bot API арқылы жіберу шегі — <b>{human_size(TELEGRAM_UPLOAD_THRESHOLD)}</b>. "
            + large
        )
    else:
        text = PLUS_TEXT
        if PLUS_LIMIT > 0:
            text += f"\nФайл шегі — {human_size(PLUS_LIMIT)}."
        for months, price in plus.PRICES.items():
            buttons.button(text=f"{months} ай · {price} ⭐️", callback_data=f"plan:show:{months}")
    for key, label in (("start", "🏠 Басты бет"), ("help", "📖 Нұсқаулық"), ("plus", "🚀 Plus")):
        if key != page:
            buttons.button(text=label, callback_data="info:" + key)
    if page == "plus":
        buttons.adjust(2, 2, 1, 2)
    return {"text": text, "reply_markup": buttons.as_markup()}


@router.message(Command("start"))
async def cmd_start(message: Message):
    await safe_send_message(str(message.chat.id), **info_page("start"))


@router.message(Command("help"))
async def cmd_help(message: Message):
    await safe_send_message(str(message.chat.id), **info_page("help"))


@router.callback_query(lambda q: q.data in ("info:start", "info:help", "info:plus"))
async def navigate_info(callback: CallbackQuery):
    await callback.answer()
    if isinstance(callback.message, Message):
        page = callback.data.split(":")[1]
        content = info_page(page)
        if page == "plus" and callback.message.chat.type == "private":
            end = await plus.expiry(DB_PATH, callback.from_user.id)
            if end > time.time():
                content["text"] += f"\n✅ Plus мерзімі — {plus.until(end)} дейін."
        await safe_edit_message(str(callback.message.chat.id), callback.message.message_id, **content)


plus.register(router, lambda: DB_PATH)


@router.message()
async def handle_message(message: Message):
    if not message.from_user or message.sender_chat:
        return
    chat = str(message.chat.id)
    links = find_links(message.text or message.caption or "")
    # A private library export carries its link key in the filename.
    if not links and getattr(message.chat, "type", None) == "private" and not (message.text or message.caption):
        audio = getattr(message, "audio", None)
        item = audio or getattr(message, "document", None)
        name = getattr(item, "file_name", "") or ""
        if name.lower().endswith(".zip") and int(chat) == message.from_user.id:
            result = await tracked(chat, message.from_user.id, lambda: import_zip(
                bot, DB_PATH, message.from_user.id, item, TELEGRAM_UPLOAD_THRESHOLD))
            if result is None:
                return
            await safe_send_message(chat, result)
            return
        url = file_link(name)
        if url and (audio or (getattr(item, "mime_type", "") or "").startswith("audio/")):
            links = [url]
    if not links:
        if message.chat.type == "private":
            await safe_send_message(chat, "Бейненің сілтемесін жібер.")
        return
    if (message.text or "").lstrip().startswith("/"):
        return
    paid = await plus.active(DB_PATH, message.from_user.id)
    link_limit = max(plus.SLOTS, MAX_LINKS_PER_MESSAGE) if paid else MAX_LINKS_PER_MESSAGE
    if len(links) > link_limit:
        await safe_send_message(chat, f"Алғашқы {link_limit} сілтемені ғана өңдеймін.")
    private = getattr(message.chat, "type", None) == "private"
    owner = message.from_user.id
    if private and len(links) == 1 and music_key(links[0]):
        audio = getattr(message, "audio", None)
        doc = getattr(message, "document", None)
        video = getattr(message, "video", None)
        photos = getattr(message, "photo", None)
        attachment = None
        if audio:
            attachment = ("audio", audio.file_id)
        elif video:
            attachment = ("video", video.file_id)
        elif photos:
            attachment = ("photo", photos[-1].file_id)
        elif doc and (doc.mime_type or "").startswith(("audio/", "video/", "image/")):
            attachment = ("document", doc.file_id)
        words = (message.text or "").partition("\n")[2].strip()
        if words and message.text.splitlines()[0].strip() == links[0]:
            attachment = ("lyrics", words)
        if attachment:
            await personal_audio(DB_PATH, owner, links[0], attachment)
            await safe_send_message(chat, "Сақталды. Қайта алу үшін осы сілтемені жібер.")
            return

    async def process_link(url):
        try:
            drive = drive_link(url)
            pin = pin_link(url)
        except ValueError as exc:
            await safe_send_message(chat, html.escape(str(exc)))
            return
        if drive or pin:
            service = "Google Drive" if drive else "Pinterest"
            status = await safe_send_message(chat, f"{service} сілтемесі тексеріліп жатыр…")
            if not status:
                return
            mid = status.message_id
            await current_transfer().attach(mid, f"🔽 {service} файлы жүктеліп жатыр…")
            async with queue.slot(owner, plus.SLOTS if paid else CONCURRENT_DOWNLOADS):
                with tempfile.TemporaryDirectory(prefix="qazmedia_") as folder:
                    limit = source_limit(paid)
                    path = media = None
                    try:
                        if drive:
                            started = time.monotonic()
                            path = await drive_file(drive, Path(folder), limit)
                            logger.info("Drive жүктелді, %d байт, %.2f с", path.stat().st_size,
                                        time.monotonic() - started)
                            await transfer_progress(chat, mid,
                                f"📤 Google Drive файлы жүктелді ({human_size(path.stat().st_size)}). Telegram-ға жіберіліп жатыр…")
                        else:
                            media = await btch(pin)
                            if media:
                                path = await pin_file(media, Path(folder), limit)
                    except Unavailable as exc:
                        if drive:
                            await safe_edit_message(chat, mid, html.escape(str(exc)))
                            return
                    except ValueError as exc:
                        await safe_edit_message(chat, mid, html.escape(str(exc)))
                        return
                    except Exception:
                        logger.warning("%s жүктеу үзілді", service, exc_info=True)
                        if drive:
                            await safe_edit_message(chat, mid, "Google Drive файлын жүктеу үзілді.")
                            return
                    if path:
                        size = path.stat().st_size
                        if size > TELEGRAM_UPLOAD_THRESHOLD:
                            await large_file(chat, mid, path, size, paid)
                        else:
                            await send_via_bot_api(chat, mid, path, size, drive_document_fallback=bool(drive))
                        return
                    if not media:
                        image = await pin_image(pin)
                        if image:
                            try:
                                await bot.send_photo(chat_id=chat, photo=image[1])
                                await safe_edit_message(chat, mid, "✅ Сурет жіберілді.")
                                return
                            except TelegramBadRequest:
                                pass
            await safe_edit_message(chat, mid, "Pinterest бейнесі үшін сапаны таңда.")
            url = pin
        if private and music_key(url):
            saved = await personal_audio(DB_PATH, owner, url, many=True)
            for kind, file_id in saved:
                if kind == "lyrics":
                    await safe_send_message(chat, html.escape(file_id))
                    continue
                method = getattr(bot, "send_" + kind)
                try:
                    await method(chat_id=chat, **{kind: file_id})
                except TelegramBadRequest:
                    await safe_send_message(chat, "Сақталған файл ашылмады. Файлды қайта жібер.")
            if saved:
                return
        async with queue.slot(owner, plus.SLOTS if paid else CONCURRENT_DOWNLOADS):
            if post_candidate(url):
                try:
                    if await send_post_image(bot, chat, url):
                        return
                except TelegramNetworkError:
                    await safe_send_message(chat, "Суреттің жеткенін Telegram растамады.")
                    return
                except Exception:
                    logger.warning("Жазбаны автоматты анықтау сәтсіз", exc_info=True)

            def actions(video, cover):
                token = uuid.uuid4().hex
                PENDING_JOBS[token] = (chat, owner, video, cover)
                asyncio.get_running_loop().call_later(900, PENDING_JOBS.pop, token, None)
                return token

            async def send_large(path, size):
                status = await safe_send_message(chat, "Threads бейнесі жіберіліп жатыр…")
                if status:
                    await current_transfer().attach(status.message_id, "📤 Threads бейнесі жіберіліп жатыр…")
                    return await large_file(chat, status.message_id, path, size, paid)
                return False

            transfer = (source_limit(paid),
                        TELEGRAM_UPLOAD_THRESHOLD, send_large)
            if await handle_platform(bot, safe_send_message, chat, url, actions, transfer, (DB_PATH, owner) if private else None):
                return
        key = uuid.uuid4().hex
        async with pending_jobs_lock:
            PENDING_JOBS[key] = (chat, owner, url)
        timer = asyncio.get_running_loop().call_later(900, PENDING_JOBS.pop, key, None)
        prompt = await safe_send_message(
            chat, f"<code>{html.escape(url[:500])}</code>\nСапаны таңда. Таңдауға 15 минут беріледі.",
            reply_markup=quality_keyboard(key, url, paid), disable_web_page_preview=True,
        )
        if not prompt:
            timer.cancel()
            PENDING_JOBS.pop(key, None)


    # Initialize the private library before concurrent collection lookups.
    if private and len(links) > 1:
        first = next((url for url in links if music_key(url)), None)
        if first:
            await personal_audio(DB_PATH, owner, first)
    await asyncio.gather(*(tracked(chat, owner, lambda u=url: process_link(u)) for url in links[:link_limit]))


@router.callback_query()
async def process_quality(callback: CallbackQuery):
    key, _, choice = (callback.data or "").partition("|")
    message = callback.message
    error = None
    locked = choice in plus.PREMIUM and not await plus.active(DB_PATH, callback.from_user.id)
    async with pending_jobs_lock:
        job = PENDING_JOBS.get(key)
        if not job or not message:
            error = "Таңдау мерзімі аяқталды немесе сұрау өңделді."
        elif job[:2] != (str(message.chat.id), callback.from_user.id):
            error = "Сапаны сілтемені жіберген адам ғана таңдай алады."
        elif locked:
            error = "Бұл сапа Plus жазылымына кіреді. Боттың жеке чатында /start → Plus."
        elif len(job) == 4:
            if choice not in ("audio", "cover") or (choice == "cover" and not job[3]):
                error = "Мұндай таңдау жоқ."
            else:
                chat, owner, url, cover = job
        elif choice not in QUALITY_OPTIONS + ["cancel", "photo"]:
            error = "Мұндай сапа жоқ."
        else:
            chat, owner, url = PENDING_JOBS.pop(key)
    if error:
        await callback.answer(error, show_alert=True)
        return
    async def acknowledge():
        try:
            await callback.answer("Сұрау қабылданды")
        except (TelegramBadRequest, TelegramNetworkError):
            logger.debug("Батырма жауабы жетпеді")

    if len(job) == 4:
        await acknowledge()
        if choice == "cover":
            await bot.send_photo(chat_id=chat, photo=cover)
            return
        progress = await safe_send_message(chat, "Дыбыс дайындалып жатыр…")
        if progress:
            await tracked(chat, owner, lambda: download_and_send(
                chat, progress.message_id, url, "audio", user_id=owner), progress.message_id)
        return
    if choice == "cancel":
        await asyncio.gather(acknowledge(), safe_edit_message(
            chat, message.message_id, "Сұрау тоқтатылды.", reply_markup=None))
        return
    await asyncio.gather(acknowledge(), tracked(chat, owner, lambda: download_and_send(
        chat, message.message_id, url, choice, user_id=owner), message.message_id))


async def main():
    validate_config()
    try:
        await init_db()
        await init_telethon()
        await dp.start_polling(bot, close_bot_session=False)
    finally:
        await close_telethon()
        await bot.session.close()


async def setup_session():
    from telethon import TelegramClient
    if not TELETHON_API_ID or not TELETHON_API_HASH:
        raise SystemExit(".env ішіндегі TELETHON_API_ID және TELETHON_API_HASH мәндерін тексер.")
    os.umask(0o077)
    Path(TELETHON_SESSION).parent.mkdir(parents=True, exist_ok=True)
    async with TelegramClient(TELETHON_SESSION, TELETHON_API_ID, TELETHON_API_HASH) as client:
        if await client.is_user_authorized():
            print("Сеанс дайын. Ботты іске қосуға болады.")


if __name__ == "__main__":
    import sys
    asyncio.run(setup_session() if "--setup-session" in sys.argv else main())


