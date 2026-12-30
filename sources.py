import asyncio
import json
import os
import re
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urljoin, urlsplit

import aiohttp
from platforms import metadata


def pin_link(url):
    p = urlsplit(url)
    host = p.netloc.lower()
    if host == "pin.it" and re.fullmatch(r"/[\w-]+/?", p.path):
        return "https://pin.it" + p.path
    if host in ("pinterest.com", "www.pinterest.com", "m.pinterest.com") and re.fullmatch(r"/pin/\d+/?", p.path):
        return "https://www.pinterest.com" + p.path


def pin_media(data):
    for kind in ("video", "image"):
        src = data.get(kind)
        if kind == "image" and data.get("isVideo"):
            return None
        if isinstance(src, str) and re.match(r"^https://[a-zA-Z0-9.-]+\.pinimg\.com/", src):
            return kind, src


async def btch(url):
    link = pin_link(url)
    if not link or os.getenv("BTCH_PINTEREST") != "1":
        return None
    try:
        proc = await asyncio.create_subprocess_exec(
            "node", str(Path(__file__).with_name("pin.cjs")), link,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
            env={"PATH": os.environ.get("PATH", ""), "HOME": os.environ.get("HOME", "")})
        try:
            out, _ = await asyncio.wait_for(proc.communicate(), 15)
            if proc.returncode == 0:
                return pin_media(json.loads(out.splitlines()[-1]))
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
    except (OSError, TimeoutError, ValueError, IndexError):
        return None


async def pin_image(link):
    try:
        tags = await metadata("Pinterest", link)
        if any(key.startswith("og:video") for key in tags) or "video" in tags.get("og:type", ""):
            return None
        return pin_media({"image": tags.get("og:image")})
    except (aiohttp.ClientError, TimeoutError, ValueError):
        return None


def drive_link(url):
    p = urlsplit(url)
    if p.netloc.lower() != "drive.google.com":
        return None
    q = parse_qs(p.query)
    match = re.match(r"^/file/d/([\w-]+)(?:/|$)", p.path)
    key = match[1] if match else q.get("id", [""])[0] if p.path in ("/open", "/uc") else ""
    if not re.fullmatch(r"[A-Za-z0-9_-]{8,200}", key):
        raise ValueError("Google Drive қалтасының орнына бір файлдың сілтемесін жібер.")
    args = {"export": "download", "id": key}
    if q.get("resourcekey"):
        args["resourcekey"] = q["resourcekey"][0]
    return "https://drive.usercontent.google.com/download?" + urlencode(args)


async def drive_file(url, folder, limit):
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=600, sock_read=45)) as session:
        for _ in range(5):
            p = urlsplit(url)
            if p.scheme != "https" or not (p.netloc in ("drive.google.com", "drive.usercontent.google.com")
                                           or p.netloc.endswith(".googleusercontent.com")):
                break
            async with session.get(url, allow_redirects=False) as response:
                if response.status in (301, 302, 303, 307, 308):
                    url = urljoin(url, response.headers.get("Location", ""))
                    continue
                if response.status != 200 or response.content_type in ("text/html", "application/xhtml+xml"):
                    break
                if (response.content_length or 0) > limit:
                    raise ValueError("Файл жіберу шегінен асады.")
                cd = response.content_disposition
                name = Path(cd.filename).name if cd and cd.filename else "drive.bin"
                path = folder / (name if name not in ("", ".", "..") else "drive.bin")
                with path.open("xb") as f:
                    async for block in response.content.iter_chunked(262144):
                        if f.tell() + len(block) > limit:
                            raise ValueError("Файл жіберу шегінен асады.")
                        f.write(block)
                if not path.stat().st_size:
                    raise ValueError("Файл бос.")
                return path
    raise ValueError("Google Drive файлды бермеді. Сілтемеге кіру және жүктеу рұқсатын тексер.")
