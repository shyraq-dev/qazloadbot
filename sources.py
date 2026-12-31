import asyncio
import json
import logging
import tempfile
from html.parser import HTMLParser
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


def unwrap(data):
    for _ in range(4):
        if not isinstance(data, dict) or data.get("success") is False or data.get("status") is False:
            return {}
        child = data.get("data") or data.get("result")
        if not isinstance(child, dict):
            return data
        data = child
    return {}


def pin_media(data):
    data = unwrap(data)
    for kind in ("video", "image"):
        variants = data.get(kind + "s") or {}
        if not isinstance(variants, dict):
            variants = {}
        candidates = [data.get(kind + "_url"), data.get(kind), *variants.values()]
        def width(item):
            return item.get("width") if isinstance(item, dict) and isinstance(item.get("width"), int) else 0
        for item in sorted(candidates, key=width, reverse=True):
            src = item.get("url") if isinstance(item, dict) else item
            if not isinstance(src, str) or not re.match(r"^https://[a-zA-Z0-9.-]+\.pinimg\.com/", src):
                continue
            if ".m3u8" not in src.lower():
                return kind, src
        if kind == "video" and (data.get("is_video") or data.get("isVideo") or any(candidates)):
            return None


async def provider(kind, link):
    if os.getenv("BTCH_" + kind.upper(), "1") == "0":
        return {}
    try:
        proc = await asyncio.create_subprocess_exec(
            "node", str(Path(__file__).with_name("media.cjs")), kind, link,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
            env={k: v for k, v in os.environ.items() if k.upper() in {
                "PATH", "HOME", "NODE_EXTRA_CA_CERTS", "NODE_USE_ENV_PROXY",
                "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "SSL_CERT_FILE"}})
        try:
            out, _ = await asyncio.wait_for(proc.communicate(), 8 if kind == "gdrive" else 35)
            if proc.returncode == 0:
                return unwrap(json.loads(out.splitlines()[-1]))
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
    except (OSError, TimeoutError, ValueError, IndexError):
        pass
    return {}


async def btch(url):
    link = pin_link(url)
    if link:
        data = await provider("pinterest", link)
        return pin_media(data)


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
    match = re.match(r"^/file/(?:u/\d+/)?d/([\w-]+)(?:/|$)", p.path)
    key = match[1] if match else q.get("id", [""])[0] if p.path in ("/open", "/uc") else ""
    if not re.fullmatch(r"[A-Za-z0-9_-]{8,200}", key):
        raise ValueError("Google Drive қалтасының орнына бір файлдың сілтемесін жібер.")
    args = {"export": "download", "id": key}
    if q.get("resourcekey"):
        args["resourcekey"] = q["resourcekey"][0]
    return "https://drive.usercontent.google.com/download?" + urlencode(args)


class DriveForm(HTMLParser):
    def __init__(self):
        super().__init__()
        self.action = None
        self.fields = {}
        self.active = False

    def handle_starttag(self, tag, attrs):
        attr = dict(attrs)
        if tag == "form":
            self.active = attr.get("id") == "download-form"
            if self.active:
                self.action = attr.get("action")
        if self.active and tag == "input" and attr.get("name") and attr.get("type") == "hidden":
            self.fields[attr["name"]] = attr.get("value") or ""

    def handle_endtag(self, tag):
        if tag == "form":
            self.active = False


def allowed(url, pin=False):
    if not isinstance(url, str):
        return False
    try:
        p = urlsplit(url)
    except ValueError:
        return False
    if p.scheme != "https" or not re.fullmatch(r"[a-zA-Z0-9.-]+", p.netloc):
        return False
    if pin:
        return p.netloc.endswith(".pinimg.com")
    return (p.netloc in ("drive.google.com", "drive.usercontent.google.com", "docs.google.com")
            or p.netloc.endswith(".googleusercontent.com"))


class Unavailable(ValueError):
    pass


async def fetch_file(url, folder, limit, name="drive.bin", pin=False):
    async with aiohttp.ClientSession(trust_env=True, timeout=aiohttp.ClientTimeout(total=600, sock_read=45)) as session:
        for _ in range(6):
            if not allowed(url, pin):
                break
            async with session.get(url, allow_redirects=False) as response:
                if response.status in (301, 302, 303, 307, 308):
                    url = urljoin(url, response.headers.get("Location", ""))
                    continue
                if response.status != 200:
                    logging.info("Media HTTP %d from %s", response.status, urlsplit(url).hostname)
                    break
                if response.content_type in ("text/html", "application/xhtml+xml"):
                    if pin or not hasattr(response.content, "read"):
                        break
                    form = DriveForm()
                    body = bytearray()
                    async for block in response.content.iter_chunked(16384):
                        body.extend(block)
                        if len(body) > 524288:
                            break
                    form.feed(body.decode("utf-8", "replace"))
                    if not form.action or "confirm" not in form.fields:
                        break
                    action = urljoin(url, form.action)
                    url = action + ("&" if "?" in action else "?") + urlencode(form.fields)
                    continue
                if pin and not response.content_type.startswith(("image/", "video/", "application/octet-stream")):
                    break
                if (response.content_length or 0) > limit:
                    raise ValueError("Файл жіберу шегінен асады.")
                cd = response.content_disposition
                if not pin and cd and cd.filename:
                    name = cd.filename
                name = Path(str(name).replace(chr(92), "/")).name
                if name in ("", ".", "..") or chr(0) in name or len(name.encode()) > 240:
                    name = "drive.bin"
                path = folder / name
                with path.open("xb") as f:
                    async for block in response.content.iter_chunked(262144):
                        if f.tell() + len(block) > limit:
                            raise ValueError("Файл жіберу шегінен асады.")
                        f.write(block)
                if (response.content_length and not getattr(response, "headers", {}).get("Content-Encoding")
                        and path.stat().st_size != response.content_length):
                    raise Unavailable("Файл толық жүктелмеді.")
                if not path.stat().st_size:
                    raise Unavailable("Файл бос.")
                return path
    raise Unavailable("Pinterest медиасы ашылмады." if pin else
                      "Google Drive файлды бермеді. Сілтемеге кіру және жүктеу рұқсатын тексер.")


async def drive_file(url, folder, limit):
    args = parse_qs(urlsplit(url).query)
    key = args["id"][0]
    link = f"https://drive.google.com/file/d/{key}/view"
    if args.get("resourcekey"):
        link += "?" + urlencode({"resourcekey": args["resourcekey"][0]})
    data = await provider("gdrive", link)
    direct = next((data.get(k) for k in ("downloadUrl", "download_url", "download", "url", "link")
                   if allowed(data.get(k))), None)
    name = data.get("filename") or data.get("fileName") or data.get("name") or "drive.bin"
    # A provider URL can expire. Preserve the resource key on Google's own routes.
    fallback = "https://drive.google.com/uc?" + urlencode(args, doseq=True)
    routes = list(dict.fromkeys(u for u in (direct, url, fallback) if u))
    for index, route in enumerate(routes):
        dest = folder if not index else Path(tempfile.mkdtemp(dir=folder))
        try:
            return await fetch_file(route, dest, limit, name)
        except (Unavailable, aiohttp.ClientError, TimeoutError) as exc:
            logging.warning("Drive attempt %d/%d: %s", index+1, len(routes), type(exc).__name__)
            if index == len(routes)-1:
                raise


async def pin_file(media, folder, limit):
    kind, src = media
    ext = Path(urlsplit(src).path).suffix.lower()
    if kind == "video":
        ext = ".mp4"
    elif ext not in (".png", ".webp", ".gif", ".jpeg", ".jpg"):
        ext = ".jpg"
    return await fetch_file(src, folder, limit, "Pinterest" + ext, pin=True)
