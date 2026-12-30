"""Public spoken podcasts and conversions of Telegram uploads."""
import asyncio
import html
import tempfile
import re
from pathlib import Path
from urllib.parse import urlsplit

import aiohttp
from aiogram.types import FSInputFile
from aiogram.exceptions import TelegramAPIError
from platforms import metadata


def episode_url(url):
    parts = urlsplit(url)
    return (parts.hostname == "open.spotify.com" and
            re.fullmatch(r"/(?:intl-[a-z]+/)?episode/[A-Za-z0-9]+/?", parts.path))


def match_episode(title, rows):
    def normalized(s):
        return " ".join(s.casefold().split())
    matches = {}
    for row in rows:
        if row.get("kind") != "podcast-episode" or row.get("episodeContentType") != "audio":
            continue
        if any(g.get("id") == "1310" or g.get("name") == "Music" for g in row.get("genres", [])):
            continue
        src = row.get("episodeUrl", "")
        if not src.startswith("https://") or normalized(row["trackName"]) != normalized(title):
            continue
        matches[src] = row
    if len(matches) == 1:
        return next(iter(matches.values()))


async def search_episode(title):
    async with aiohttp.ClientSession(trust_env=True, timeout=aiohttp.ClientTimeout(total=12)) as session:
        params = {"term": title[:160], "media": "podcast", "entity": "podcastEpisode", "limit": 25}
        async with session.get("https://itunes.apple.com/search", params=params) as res:
            res.raise_for_status()
            return match_episode(title, (await res.json(content_type=None)).get("results", []))


async def podcast(bot, send, chat, url=None, title=""):
    try:
        if url:
            title = (await metadata("Spotify", url)).get("og:title", "")
        row = await search_episode(title) if title else None
    except (aiohttp.ClientError, TimeoutError, ValueError, KeyError):
        row = None
    if not title:
        await send(chat, "Spotify атауды бермеді. /podcast пәрменінен кейін эпизодтың толық атауын жаз.")
        return
    if not row:
        await send(chat, "Ашық каталогтан атауы дәл келетін бірегей аудиоэпизод табылмады.")
        return
    label = f"{row.get('collectionName', '')} — {row['trackName']}"
    try:
        await bot.send_audio(chat_id=chat, audio=row["episodeUrl"], caption=html.escape(label[:450]),
                             request_timeout=600)
    except TelegramAPIError:
        await send(chat, "Жіберілгені расталмады. " +
                   f'<a href="{html.escape(row["episodeUrl"], quote=True)}">Эпизодты ашу</a>')


async def convert(source, output, canvas):
    opts = (["-t", "8", "-an", "-vf", "scale=trunc(iw/2)*2:trunc(ih/2)*2",
             "-c:v", "libx264", "-preset", "veryfast", "-pix_fmt", "yuv420p", "-movflags", "+faststart"]
            if canvas else ["-vn", "-c:a", "libmp3lame", "-b:a", "192k"])
    proc = await asyncio.create_subprocess_exec(
        "ffmpeg", "-nostdin", "-v", "error", "-protocol_whitelist", "file,pipe",
        "-format_whitelist", "mov,mp4,m4a,3gp,3g2,mj2,mp3,wav,ogg,flac,aac,matroska,webm,avi",
        "-i", str(source), *opts, str(output), stderr=asyncio.subprocess.DEVNULL)
    try:
        if await asyncio.wait_for(proc.wait(), 180):
            raise ValueError("Unsupported media")
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()


async def convert_reply(bot, send, message, canvas):
    chat = str(message.chat.id)
    reply = getattr(message, "reply_to_message", None)
    media = next((getattr(reply, k, None) for k in ("video", "audio", "voice", "animation", "document")
                  if getattr(reply, k, None)), None)
    if not media or not reply.from_user or reply.from_user.id != message.from_user.id:
        await send(chat, "Өзің жіберген файлға жауап ретінде пәрменді жаз.")
        return
    if (media.file_size or 0) > 20 * 1024**2:
        await send(chat, "Түрлендіру үшін 20 МиБ-тан аспайтын файл жібер.")
        return
    with tempfile.TemporaryDirectory(prefix="qazconvert_") as tmp:
        source = Path(tmp) / "upload"
        output = Path(tmp) / ("canvas.mp4" if canvas else "audio.mp3")
        try:
            await bot.download(media, destination=source, timeout=180)
            await convert(source, output, canvas)
            if canvas:
                await bot.send_animation(chat_id=chat, animation=FSInputFile(output), request_timeout=600)
            else:
                await bot.send_audio(chat_id=chat, audio=FSInputFile(output), request_timeout=600)
        except (ValueError, OSError, TimeoutError, TelegramAPIError):
            await send(chat, "Файлды түрлендіру немесе жіберу аяқталмады. Файл пішімін және FFmpeg орнатылғанын тексер.")
