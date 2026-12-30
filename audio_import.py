"""Private Telegram audio imports. Never request audio from a service."""
import asyncio
import logging
import os
import re
import tempfile
import zipfile
from pathlib import Path

from aiogram.types import FSInputFile
from platforms import metadata, platform, download_cover, personal_audio

slots = asyncio.Semaphore(2)
archives = asyncio.Semaphore(1)
MAX = 20 * 1024**2
PREFIX = {"suno-s": "https://suno.com/s/", "suno-song": "https://suno.com/song/",
          "spotify-track": "https://open.spotify.com/track/"}
FORMATS = {".mp3":"mp3", ".wav":"wav", ".m4a":"mov", ".ogg":"ogg", ".flac":"flac"}


def file_link(name):
    match = re.fullmatch(r"(?:.+ - )?(suno-s|suno-song|spotify-track)-([A-Za-z0-9_-]{1,80})"
                         r"(?: \(\d+\))?\.(?:mp3|m4a|ogg|flac|wav)", name or "")
    return PREFIX[match[1]] + match[2] if match else None


def unpack(path):
    result = {}
    with zipfile.ZipFile(path) as archive:
        items = [i for i in archive.infolist() if not i.is_dir()]
        if len(items) > 20 or sum(i.file_size for i in items) > 60 * 1024**2:
            raise ValueError("Archive too large")
        for index, item in enumerate(items):
            name = Path(item.filename)
            url = file_link(name.name)
            if not url or url in result or item.file_size > MAX:
                continue
            # Never extract archive paths or symlinks.
            target = path.parent / (str(index) + name.suffix)
            target.write_bytes(archive.read(item))
            result[url] = target
    return result, len(items)


async def encode(src, dest, title, artist, image, limit):
    args = ["ffmpeg", "-nostdin", "-loglevel", "error", "-xerror", "-y",
            "-protocol_whitelist", "file", "-f", FORMATS[src.suffix], "-i", str(src)]
    if image:
        args += ["-f", "image2", "-pattern_type", "none", "-i", str(image)]
    args += ["-map", "0:a:0", "-map_metadata", "0", "-metadata", "title="+title]
    if artist:
        args += ["-metadata", "artist="+artist]
    if dest.suffix == ".mp3":
        args += ["-id3v2_version", "3", "-c:a", "copy"] if src.suffix == ".mp3" else [
            "-id3v2_version", "3", "-c:a", "libmp3lame", "-q:a", "2"]
        if image:
            args += ["-map", "1:v:0", "-c:v", "mjpeg",
                     "-disposition:v", "attached_pic", "-metadata:s:v", "comment=Cover (front)"]
    else:
        args += ["-c:a", "pcm_s16le"]
    proc = await asyncio.create_subprocess_exec(*args, "-fs", str(limit+65536), str(dest),
                                                stderr=asyncio.subprocess.DEVNULL)
    try:
        if await asyncio.wait_for(proc.wait(), 120) or not 0 < dest.stat().st_size <= limit:
            raise ValueError("Conversion failed or file too large")
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()


async def publish(bot, db, owner, url, src, limit):
    service = platform(url)
    tags = {}
    image = None
    fmt = "wav" if os.getenv("LIBRARY_FORMAT", "").lower() == "wav" else "mp3"
    dest = src.with_suffix(".out."+fmt)
    try:
        tags = await metadata(service, url) or {}
        cover = tags.get("og:image") or tags.get("twitter:image")
        if cover:
            art = await download_cover(cover, service)
            image = src.with_suffix(Path(art.filename).suffix)
            image.write_bytes(art.data)
    except Exception:
        logging.info("No artwork available for %s", service)
        image = None
    title = (tags.get("og:title") or tags.get("twitter:title") or url.split("?")[0].rstrip("/").split("/")[-1])[:180]
    artist = ""
    if service == "Spotify":
        title, _, artist = title.partition(" — ")
    try:
        await encode(src, dest, title, artist, image if fmt == "mp3" else None, limit)
    except ValueError:
        if not image or fmt != "mp3":
            raise
        await encode(src, dest, title, artist, None, limit)
    file = FSInputFile(dest, filename=re.sub(r'[/\\\x00-\x1f]', '_', title)[:70]+"."+fmt)
    if fmt == "mp3":
        sent = await bot.send_audio(chat_id=owner, audio=file, request_timeout=600)
        pair = ("audio", sent.audio.file_id)
    else:
        sent = await bot.send_document(chat_id=owner, document=file, request_timeout=600)
        pair = ("document", sent.document.file_id)
    await personal_audio(db, owner, url, pair)
    if image:
        try:
            photo = await bot.send_photo(chat_id=owner, photo=FSInputFile(image))
            await personal_audio(db, owner, url, ("photo", photo.photo[-1].file_id))
        except Exception:
            logging.warning("Artwork delivery failed")


async def import_zip(bot, db, owner, item, limit):
    if not 0 < (item.file_size or 0) <= MAX:
        return "ZIP көлемі 20 МиБ-тан аспауы керек."
    async with archives:
        with tempfile.TemporaryDirectory(prefix="qaz_audio_") as tmp:
            path = Path(tmp) / "library.zip"
            try:
                await bot.download(item, destination=path, timeout=120)
                files, total = await asyncio.to_thread(unpack, path)
            except Exception:
                return "ZIP ашылмады. 20 файлға дейін, ашылғанда барлығы 60 МиБ-қа дейін."

            async def worker(url, src):
                async with slots:
                    try:
                        await publish(bot, db, owner, url, src, limit)
                        return 1
                    except Exception as exc:
                        logging.warning("Audio import: %s", type(exc).__name__)
                        return 0

            count = sum(await asyncio.gather(*(worker(*pair) for pair in files.items())))
            return f"Сақталған аудио саны — {count}/{total}. Өткізілгені — {total-count}."
