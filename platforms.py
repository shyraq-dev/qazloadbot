"""Public post media and music metadata only."""
import codecs
from spotify_info import track_info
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
    "Threads": ("threads.net", "threads.com"),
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


async def metadata(name, url):
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8)) as session:
        for _ in range(4):
            if (platform(url) or photo_source(url)) != name:
                break
            url = "https:" + url[url.index(":") + 1:]
            if name == "Spotify" and urlsplit(url).hostname == "open.spotify.com":
                info = await track_info(url)
                if info:
                    return info
                async with session.get("https://open.spotify.com/oembed",
                                       params={"url": url}, allow_redirects=False) as res:
                    res.raise_for_status()
                    obj = await res.json()
                    return {"og:title": obj.get("title") or "", "og:image": obj.get("thumbnail_url") or ""}
            async with session.get(url, allow_redirects=False) as res:
                if res.status in (301, 302, 303, 307, 308):
                    url = urljoin(url, res.headers.get("Location", ""))
                    continue
                res.raise_for_status()
                if res.content_type != "text/html":
                    break
                parser = Tags()
                decode = codecs.getincrementaldecoder("utf-8")("replace")
                async for chunk in res.content.iter_chunked(32768):
                    parser.feed(decode.decode(chunk))
                    if res.content.total_bytes > 2_000_000:
                        break
                return {"_images": parser.images, **parser.values, "_path": urlsplit(url).path}
    return {}


def threads_media(tags):
    for key in ("og:video:secure_url", "og:video:url", "og:video", "og:image"):
        url = tags.get(key, "")
        parsed = urlsplit(url)
        if parsed.scheme == "https" and parsed.netloc.lower().endswith((".cdninstagram.com", ".fbcdn.net")):
            return ("photo" if key == "og:image" else "video"), url
    return None


async def handle_platform(bot, send, chat, url, actions=None):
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
        tags = await metadata(name, url)
        title = tags.get("og:title") or tags.get("twitter:title")
        if title:
            text += "\n" + html.escape(title[:300])
        if name in ("Spotify", "Suno"):
            cover = tags.get("og:image") or tags.get("twitter:image") or ""
            host = urlsplit(cover).netloc.lower()
            if cover.startswith("https://") and host.endswith((".scdn.co", ".suno.ai", ".suno.com")):
                await bot.send_photo(chat_id=chat, photo=cover, caption=text, reply_markup=markup)
                return True
        if name == "Threads" and "/post/" in tags.get("_path", urlsplit(url).path):
            media = threads_media(tags)
            if media:
                kind, src = media
                if kind == "video" and actions:
                    cover = threads_media({"og:image": tags.get("og:image") or ""})
                    key = actions(src, cover[1] if cover else None)
                    buttons.button(text="Дыбыс", callback_data=f"{key}|audio")
                    if cover:
                        buttons.button(text="Мұқаба", callback_data=f"{key}|cover")
                    markup = buttons.adjust(1, 2).as_markup()
                method = bot.send_video if kind == "video" else bot.send_photo
                try:
                    await method(chat_id=chat, caption=text, reply_markup=markup, **{kind: src})
                except TelegramBadRequest:
                    from aiogram.types import BufferedInputFile
                    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=60)) as session:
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
                    await bot.send_document(chat_id=chat, document=file, caption=text, reply_markup=markup)
                if kind == "photo":
                    for image in dict.fromkeys(tags.get("_images", [])):
                        if image != src and threads_media({"og:image": image}):
                            try:
                                await bot.send_photo(chat_id=chat, photo=image)
                            except TelegramAPIError:
                                break
                return True
    except (aiohttp.ClientError, TimeoutError, ValueError, TelegramAPIError):
        logging.info("%s сілтемесін толық өңдеу мүмкін болмады", name)
    text += "\n" + {
        "Threads": "Бейне немесе сурет алынбады. Жазбаны батырма арқылы аш.",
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


async def personal_audio(db_path, user, url, attachment=None, remove=False):
    """Store only Telegram file identifiers, scoped to the private chat owner."""
    import aiosqlite
    key = music_key(url)
    if not key:
        return None
    async with aiosqlite.connect(db_path) as db:
        await db.execute("""CREATE TABLE IF NOT EXISTS personal_audio (
            owner INTEGER, link TEXT, kind TEXT, file_id TEXT, PRIMARY KEY(owner, link))""")
        if remove:
            await db.execute("DELETE FROM personal_audio WHERE owner=? AND link=?", (user, key))
        elif attachment:
            await db.execute("INSERT OR REPLACE INTO personal_audio VALUES (?,?,?,?)",
                             (user, key, *attachment))
        else:
            async with db.execute("SELECT kind,file_id FROM personal_audio WHERE owner=? AND link=?",
                                  (user, key)) as cursor:
                return await cursor.fetchone()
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
