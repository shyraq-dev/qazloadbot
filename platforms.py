"""Public post media and music metadata only."""
import asyncio
import codecs
import re
from threads_post import btch_media, combine, score, allowed, canonical
from pathlib import Path
import tempfile
from yarl import URL
from aiogram.types import FSInputFile, InputMediaPhoto
from threads_post import EmbedAlbum
from threads_post import PostParser, content, code
from aiogram.types import BufferedInputFile
from spotify_info import track_info
from spotify_media import embed
import html
import logging
from html.parser import HTMLParser
from urllib.parse import urljoin, urlsplit

import aiohttp
from aiogram.exceptions import TelegramAPIError, TelegramBadRequest
from aiogram.utils.keyboard import InlineKeyboardBuilder

DOMAINS = {
    "Spotify": ("open.spotify.com", "spotify.link", "spotify.app.link", "spoti.fi", "spotify.com"),
    "Suno": ("suno.com", "suno.ai", "app.suno.ai"),
    "Threads": ("threads.net", "threads.com", "m.threads.net", "m.threads.com"),
}


def platform(url):
    try:
        parts = urlsplit(url)
        if parts.scheme not in ("https", "http"):
            return None
        host = parts.netloc.lower().removeprefix("www.")
        return next((name for name, hosts in DOMAINS.items() if host in hosts), None)
    except ValueError:
        return None


class Tags(HTMLParser):
    def __init__(self):
        super().__init__()
        self.values = {}
        self.images = []

    def handle_starttag(self, tag, attrs):
        if tag == "meta":
            data = dict(attrs)
            key = data.get("property") or data.get("name")
            if key and data.get("content"):
                self.values.setdefault(key.lower(), data["content"])
                if key.lower() == "og:image" and len(self.images) < 20:
                    self.images.append(data["content"])


def valid_cover(url):
    parts = urlsplit(url)
    return (parts.scheme == "https" and parts.netloc.lower().endswith(
        (".scdn.co", ".spotifycdn.com", ".suno.ai", ".suno.com")))


async def download_cover(url, name):
    async with aiohttp.ClientSession(trust_env=True, timeout=aiohttp.ClientTimeout(total=20)) as session:
        for _ in range(4):
            if not valid_cover(url):
                break
            async with session.get(URL(url, encoded=True), allow_redirects=False) as res:
                if res.status in (301, 302, 303, 307, 308):
                    url = urljoin(url, res.headers.get("Location", ""))
                    continue
                res.raise_for_status()
                data = bytearray()
                async for chunk in res.content.iter_chunked(65536):
                    data.extend(chunk)
                    if len(data) > 10 * 1024**2:
                        raise ValueError("Cover too large")
                if data.startswith(b"\xff\xd8\xff"):
                    ext = "jpg"
                elif data.startswith(b"\x89PNG\r\n\x1a\n"):
                    ext = "png"
                elif data[:4] == b"RIFF" and data[8:12] == b"WEBP":
                    ext = "webp"
                else:
                    raise ValueError("Invalid image")
                return BufferedInputFile(bytes(data), f"{name}-cover.{ext}")
    raise ValueError("Invalid cover redirect")


async def metadata(name, url):
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=12), trust_env=name in ("Threads", "Spotify", "Suno")) as session:
        for _ in range(4):
            if (platform(url) or photo_source(url)) != name:
                break
            url = "https:" + url[url.index(":") + 1:]
            if name == "Spotify" and urlsplit(url).hostname == "open.spotify.com":
                info = await track_info(url)
                if info:
                    return info
                info = await embed(session, url)
                if info:
                    return info
                try:
                    async with session.get("https://open.spotify.com/oembed",
                                           params={"url": url}, allow_redirects=False) as res:
                        res.raise_for_status()
                        obj = await res.json()
                        if obj.get("thumbnail_url"):
                            return {"og:title": obj.get("title") or "", "og:image": obj["thumbnail_url"]}
                except (aiohttp.ClientError, ValueError, TimeoutError):
                    pass  # Try public page metadata below.
            async with session.get(url, allow_redirects=False) as res:
                if res.status in (301, 302, 303, 307, 308):
                    url = urljoin(url, res.headers.get("Location", ""))
                    continue
                res.raise_for_status()
                if res.content_type != "text/html":
                    break
                if name == "Threads" and urlsplit(url).path.endswith("/embed"):
                    album = EmbedAlbum()
                    raw = bytearray()
                    async for chunk in res.content.iter_chunked(32768):
                        raw.extend(chunk)
                        if len(raw) > 2_000_000:
                            break
                    album.feed(raw.decode("utf-8", "replace"))
                    return {"_album": album.items, "_path": urlsplit(url).path}
                parser = Tags()
                post = PostParser(urlsplit(url).path) if name == "Threads" else None
                received = 0
                decode = codecs.getincrementaldecoder("utf-8")("replace")
                async for chunk in res.content.iter_chunked(32768):
                    fragment = decode.decode(chunk)
                    parser.feed(fragment)
                    if post:
                        post.feed(fragment)
                    received += len(chunk)
                    if received > (8_000_000 if post else 2_000_000):
                        break
                if post:
                    parser.values.update(_media=post.media, _text=post.text, _public_html=True)
                return {"_images": parser.images, **parser.values, "_path": urlsplit(url).path}
    return {}


def threads_media(tags):
    for key in ("og:video:secure_url", "og:video:url", "og:video", "og:image"):
        url = tags.get(key, "")
        parsed = urlsplit(url)
        if parsed.scheme == "https" and parsed.netloc.lower().endswith((".cdninstagram.com", ".fbcdn.net")):
            return ("photo" if key == "og:image" else "video"), url
    return None


async def handle_platform(bot, send, chat, url, actions=None, transfer=None, library=None):
    name = platform(url)
    if not name:
        return False
    if len(url) > 2048:
        await send(chat, "Сілтеме тым ұзын. Қысқа нұсқасын жібер.")
        return True
    buttons = InlineKeyboardBuilder()
    buttons.button(text=f"{name} арқылы ашу", url=url)
    if name == "Suno":
        buttons.button(text="Өз кітапханам", url="https://suno.com/me")
    markup = buttons.adjust(1).as_markup()
    text = f"<b>{name}</b>"
    try:
        if name == "Threads":
            if re.fullmatch(r"/share/[A-Za-z0-9_-]+/?", urlsplit(url).path):
                url = await resolve_share(url) or url
            page, extra = await asyncio.gather(threads_page(url), btch_media(url), return_exceptions=True)
            if isinstance(page, BaseException):
                logging.warning("Threads page failed: %s", type(page).__name__)
                page = {}
            if isinstance(extra, BaseException):
                logging.warning("Threads provider failed: %s", type(extra).__name__)
                extra = None
            if extra is None and not canonical(url) and page.get("_path"):
                try:
                    extra = await btch_media("https://www.threads.com" + page["_path"])
                except Exception as exc:
                    logging.warning("Threads provider retry: %s", type(exc).__name__)
            tags = combine(page, extra)
        else:
            tags = await metadata(name, url)
        title = tags.get("og:title") or tags.get("twitter:title")
        if title:
            text += "\n" + html.escape(title[:300])
        if name in ("Spotify", "Suno"):
            cover = tags.get("og:image") or tags.get("twitter:image") or ""
            tracks = tags.get("_tracks") or []
            if tracks:
                text += f"\nКөрсетілген шығарма саны — {len(tracks)}"
            posted = False
            if valid_cover(cover):
                try:
                    file = await download_cover(cover, name)
                    await bot.send_document(chat_id=chat, document=file, caption=text,
                                            reply_markup=markup, request_timeout=120)
                    posted = True
                except (aiohttp.ClientError, ValueError, TimeoutError, TelegramBadRequest) as exc:
                    logging.warning("%s cover: %s", name, type(exc).__name__)
                    try:
                        await bot.send_photo(chat_id=chat, photo=cover, caption=text, reply_markup=markup)
                        posted = True
                    except TelegramBadRequest:
                        logging.warning("%s cover URL rejected", name)
            if tracks:
                if not posted:
                    await send(chat, text, reply_markup=markup)
                await send_collection(bot, send, chat, tracks, library)
                return True
            if posted:
                return True
        if name == "Threads" and code(tags.get("_path", urlsplit(url).path)):
            body, items = content(tags)
            if body:
                for start in range(0, len(body), 2000):
                    await send(chat, html.escape(body[start:start+2000]), disable_web_page_preview=True)
            logging.info("Threads: text=%d video=%d photo=%d btch=%s", len(body),
                         sum(i[0] == "video" for i in items), sum(i[0] == "photo" for i in items),
                         "album" if isinstance(extra, list) else extra[0] if extra else "none")
            failed = 0
            if (tags.get("_album") or tags.get("_public_html")) and len(items) >= 2 and all(i[0] == "photo" for i in items):
                items, failed = await send_photo_album(bot, chat, items)
            for kind, src, cover in items:
                controls = InlineKeyboardBuilder()
                controls.button(text="Threads арқылы ашу", url=url)
                if kind == "video" and actions:
                    key = actions(src, cover)
                    controls.button(text="Дыбыс", callback_data=f"{key}|audio")
                    if cover:
                        controls.button(text="Мұқаба", callback_data=f"{key}|cover")
                try:
                    await deliver_thread(bot, chat, kind, src, controls.adjust(1, 2).as_markup(), transfer)
                except (aiohttp.ClientError, TimeoutError, ValueError, TelegramAPIError, OSError) as exc:
                    logging.warning("Threads %s: %s", kind, type(exc).__name__)
                    backup = tags.get("_fallback")
                    if backup and backup[0][0] == kind and backup[0][1] != src and isinstance(
                            exc, (TelegramBadRequest, ValueError, aiohttp.ClientError, TimeoutError)):
                        try:
                            await deliver_thread(bot, chat, kind, backup[0][1], controls.adjust(1, 2).as_markup(), transfer)
                            continue
                        except (aiohttp.ClientError, TimeoutError, ValueError, TelegramAPIError, OSError):
                            pass
                    if kind == "video" and cover:
                        try:
                            await deliver_thread(bot, chat, "photo", cover, markup)
                            await send(chat, "Бейне жіберілмеді. Тек мұқабасы қолжетімді.")
                            continue
                        except (aiohttp.ClientError, TimeoutError, ValueError, TelegramAPIError, OSError):
                            pass
                    failed += 1
            if failed:
                await send(chat, f"{failed} файлдың жіберілгені расталмады.", reply_markup=markup)
            if body or items or tags.get("_album"):
                return True
    except (aiohttp.ClientError, TimeoutError, ValueError, TelegramAPIError, OSError):
        logging.info("%s сілтемесін толық өңдеу мүмкін болмады", name)
    text += "\n" + {
        "Threads": "Ашық жазбаның мәтіні мен медиасы алынбады. Жазбаны батырма арқылы аш.",
        "Spotify": "Тыңдау үшін Spotify қолданбасында аш.",
        "Suno": "Өзің жасаған әнді кітапханаңнан жүктей аласың.",
    }[name]
    await send(chat, text, reply_markup=markup, disable_web_page_preview=True)
    return True


def music_key(url):
    name = platform(url)
    if name not in ("Spotify", "Suno"):
        return None
    path = urlsplit(url).path.rstrip("/")
    if not path:
        return None
    return name + ":" + urlsplit(url).hostname + path


async def personal_audio(db_path, user, url, attachment=None, remove=False, many=False):
    """Store only Telegram file identifiers, scoped to the private chat owner."""
    import aiosqlite
    key = music_key(url)
    if not key:
        return None
    async with aiosqlite.connect(db_path) as db:
        await db.execute("""CREATE TABLE IF NOT EXISTS personal_audio (
            owner INTEGER, link TEXT, kind TEXT, file_id TEXT, PRIMARY KEY(owner, link))""")
        await db.execute("""CREATE TABLE IF NOT EXISTS private_media (
            owner INTEGER, link TEXT, kind TEXT, value TEXT, PRIMARY KEY(owner, link, kind))""")
        pair = (user, key)
        if remove:
            await db.execute("DELETE FROM personal_audio WHERE owner=? AND link=?", pair)
            await db.execute("DELETE FROM private_media WHERE owner=? AND link=?", pair)
        elif attachment:
            await db.execute("""INSERT OR IGNORE INTO private_media
                SELECT owner,link,kind,file_id FROM personal_audio WHERE owner=? AND link=?""", pair)
            await db.execute("DELETE FROM personal_audio WHERE owner=? AND link=?", pair)
            await db.execute("INSERT OR REPLACE INTO private_media VALUES (?,?,?,?)", (*pair, *attachment))
        else:
            async with db.execute("SELECT kind,value FROM private_media WHERE owner=? AND link=? ORDER BY rowid DESC",
                                  pair) as cursor:
                rows = await cursor.fetchall()
            if not rows:
                async with db.execute("SELECT kind,file_id FROM personal_audio WHERE owner=? AND link=?", pair) as cursor:
                    rows = await cursor.fetchall()
            return rows if many else (rows[0] if rows else None)
        await db.commit()


PHOTO_HOSTS = {
    "Pinterest": ("pinterest.com", "m.pinterest.com", "pin.it", "api.pinterest.com"),
    "YouTube": ("youtube.com", "m.youtube.com"),
    "Instagram": ("instagram.com", "m.instagram.com"),
    "TikTok": ("tiktok.com", "m.tiktok.com", "vm.tiktok.com", "vt.tiktok.com"),
    "VK": ("vk.com", "m.vk.com", "vk.ru", "m.vk.ru"),
}


def photo_source(url):
    try:
        parsed = urlsplit(url)
        host = parsed.netloc.lower().removeprefix("www.")
        for name, hosts in PHOTO_HOSTS.items():
            if parsed.scheme in ("http", "https") and host in hosts:
                return name
    except ValueError:
        pass
    return None


def post_candidate(url):
    name = photo_source(url)
    if not name:
        return False
    parts = urlsplit(url)
    return parts.hostname in ("vm.tiktok.com", "vt.tiktok.com") or any(
        token in parts.path for token in {
            "Pinterest": (), "YouTube": ("/post/",), "Instagram": ("/p/",),
            "TikTok": ("/photo/", "/t/"), "VK": ("/photo", "/wall")
        }[name]
    )


async def send_post_image(client, chat, url):
    if not post_candidate(url):
        return False
    name = photo_source(url)
    tags = await metadata(name, url)
    path = tags.get("_path", urlsplit(url).path)
    if name == "TikTok" and "/photo/" not in path:
        return False
    if name != "TikTok" and (any(tags.get(k) for k in (
            "og:video", "og:video:url", "og:video:secure_url")) or
            tags.get("og:type", "").startswith("video")):
        return False
    links = tags.get("_images") or [tags.get("og:image:secure_url") or
                                     tags.get("og:image") or tags.get("twitter:image")]
    sent = False
    for src in dict.fromkeys(links):
        if not src or not src.startswith("https://"):
            continue
        if name == "YouTube" and not urlsplit(src).netloc.endswith((".ggpht.com", ".googleusercontent.com")):
            continue
        try:
            await client.send_photo(chat_id=chat, photo=src, request_timeout=120)
        except TelegramBadRequest:
            try:
                await client.send_document(chat_id=chat, document=src, request_timeout=120)
            except TelegramBadRequest:
                continue
        sent = True
    return sent

async def deliver_thread(bot, chat, kind, src, markup, transfer=None):
    method = bot.send_video if kind == "video" else bot.send_photo
    kwargs = dict(chat_id=chat, reply_markup=markup, request_timeout=600)
    try:
        await method(**kwargs, **{kind: src})
        return
    except TelegramBadRequest:
        pass
    if kind == "video":
        limit = transfer[0] if transfer else 45 * 1024**2
        with tempfile.TemporaryDirectory(prefix="threads_") as folder:
            path = Path(folder) / "threads.mp4"
            await fetch_video(src, path, limit)
            size = path.stat().st_size
            if transfer and size > transfer[1]:
                if not await transfer[2](path, size):
                    raise ValueError("Threads large delivery failed")
                return
            file = FSInputFile(path, chunk_size=262144)
            try:
                await bot.send_video(**kwargs, video=file, supports_streaming=True)
            except TelegramBadRequest:
                await bot.send_document(**kwargs, document=file)
        return
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=90), trust_env=True) as session:
        async with session.get(src, allow_redirects=False) as response:
            if response.status != 200 or not response.content_type.startswith(
                    "video/" if kind == "video" else "image/"):
                raise ValueError("Медиа қолжетімсіз")
            data = bytearray()
            async for block in response.content.iter_chunked(262144):
                data.extend(block)
                if len(data) > 45 * 1024**2:
                    raise ValueError("Файл тым үлкен")
    file = BufferedInputFile(bytes(data), "threads.mp4" if kind == "video" else "threads.jpg")
    try:
        await method(**kwargs, **{kind: file})
    except TelegramBadRequest:
        await bot.send_document(**kwargs, document=file)


async def fetch_video(src, path, limit):
    timeout = aiohttp.ClientTimeout(total=600, sock_read=45)
    async with aiohttp.ClientSession(timeout=timeout, trust_env=True, headers={"Referer": "https://www.threads.com/"}) as session:
        for _ in range(5):
            if not allowed(src):
                break
            async with session.get(URL(src, encoded=True), allow_redirects=False) as response:
                if response.status in (301, 302, 303, 307, 308):
                    src = urljoin(src, response.headers.get("Location", ""))
                    continue
                response.raise_for_status()
                if response.status != 200 or (response.content_length or 0) > limit:
                    raise ValueError("Threads file size or status")
                with path.open("wb") as out:
                    async for chunk in response.content.iter_chunked(262144):
                        if out.tell() + len(chunk) > limit:
                            raise ValueError("Threads file limit")
                        out.write(chunk)
                with path.open("rb") as file:
                    header = file.read(64)
                if b"ftyp" not in header or len(header) < 12:
                    raise ValueError("Threads invalid MP4")
                return
    raise ValueError("Threads redirect")


async def threads_page(url):
    parts = urlsplit(url)
    other = "www.threads.com" if parts.hostname.endswith(".net") else "www.threads.net"
    found = {}
    body, items, poster = "", [], None
    for candidate in (url, "https://" + other + parts.path):
        try:
            page = await metadata("Threads", candidate)
            path = page.get("_path", parts.path)
            if not code(path) or ("/post/" in parts.path and code(path) != code(parts.path)):
                continue
            text, media = content(page)
        except Exception as exc:
            logging.warning("Threads page: %s", type(exc).__name__)
            continue
        if not found or score(media) > score(items):
            found = dict(page, _path=path)
            items = media
        body = body or text
        if media and media[0][0] == "photo":
            poster = media[0][1]
        if score(items)[0] or len(items) > 1:
            break
    if found.get("_path") and found.get("_public_html") and len(items) <= 1:
        target = canonical("https://www.threads.com" + found["_path"])
        if target:
            try:
                embedded = await metadata("Threads", target + "/embed")
                album = embedded.get("_album", [])
                if len(album) > 1 and code(embedded.get("_path", "")) == code(found["_path"]):
                    found["_album"] = True
                    items = album
            except (aiohttp.ClientError, TimeoutError, ValueError) as exc:
                logging.info("Threads embed: %s", type(exc).__name__)
    if poster and len(items) == 1 and items[0][0] == "video" and not items[0][2]:
        items = [("video", items[0][1], poster)]
    return {**found, "_text": body, "_media": items}

async def resolve_share(url):
    # A share token is not a post code. Only follow redirects within Threads.
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8), trust_env=True) as session:
            for _ in range(4):
                if platform(url) != "Threads" or urlsplit(url).scheme != "https":
                    break
                async with session.get(url, allow_redirects=False) as res:
                    if res.status not in (301, 302, 303, 307, 308):
                        break
                    url = urljoin(url, res.headers.get("Location", ""))
                    clean = canonical(url)
                    if clean:
                        return clean
    except (aiohttp.ClientError, TimeoutError, ValueError) as exc:
        logging.warning("Threads share: %s", type(exc).__name__)
    return None

async def send_photo_album(bot, chat, items):
    pending = list(items)
    failed = 0
    while len(pending) > 1:
        count = 9 if len(pending) == 11 else min(10, len(pending))
        batch = pending[:count]
        try:
            await bot.send_media_group(chat_id=chat, request_timeout=180,
                                       media=[InputMediaPhoto(media=src) for _, src, _ in batch])
        except TelegramBadRequest:
            # A rejected group has not been delivered. Retry each remaining photo.
            return pending, failed
        except TelegramAPIError:
            # A timeout may follow successful delivery. Avoid duplicates.
            failed += len(batch)
        del pending[:count]
    return pending, failed

async def send_collection(bot, send, chat, tracks, library):
    lines = []
    saved = {}
    if library:
        import aiosqlite
        path, owner = library
        # personal_audio already initialized the tables in the private handler.
        async with aiosqlite.connect(path) as db:
            for offset in range(0, len(tracks), 200):
                keys = ["Spotify:open.spotify.com/track/" + t[0] for t in tracks[offset:offset+200]]
                marks = ",".join("?" for _ in keys)
                for table, column in (("personal_audio","file_id"), ("private_media","value")):
                    async with db.execute(
                        f"SELECT link,{column} FROM {table} WHERE owner=? AND kind='audio' AND link IN ({marks})",
                        (owner, *keys)) as cursor:
                        saved.update(await cursor.fetchall())
    for i, (tid, name, artist) in enumerate(tracks, 1):
        label = f"{i}. {name} — {artist}"[:300]
        lines.append(f'<a href="https://open.spotify.com/track/{tid}">{html.escape(label)}</a>')
        if len(lines) >= 15 or sum(map(len,lines)) > 2600:
            await send(chat, "\n".join(lines), disable_web_page_preview=True)
            lines.clear()
    if lines:
        await send(chat, "\n".join(lines), disable_web_page_preview=True)
    for tid, _, _ in tracks:
        file_id = saved.pop("Spotify:open.spotify.com/track/" + tid, None)
        if file_id:
            try:
                await bot.send_audio(chat_id=chat, audio=file_id)
            except TelegramBadRequest:
                logging.info("Сақталған аудио қолжетімсіз")
