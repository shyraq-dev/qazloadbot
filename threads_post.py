"""Read only the requested public Threads post from page JSON."""
import json
import re
from html.parser import HTMLParser
from urllib.parse import urlsplit


def code(path):
    match = re.search(r"/(?:post|t)/([A-Za-z0-9_-]+)(?:/|$)", path)
    return match[1] if match else None


def allowed(url):
    return isinstance(url, str) and bool(re.match(
        r"^https://[A-Za-z0-9.-]+\.(?:cdninstagram\.com|fbcdn\.net|threads\.com|threads\.net)/", url))


def best(items):
    candidates = [item for item in items or [] if isinstance(item, dict) and allowed(item.get("url"))]
    return max(candidates, key=lambda i: i.get("width") or 0, default={}).get("url")


def extract(post):
    caption = post.get("caption")
    if isinstance(caption, dict):
        caption = caption.get("text")
    media = []
    for item in (post.get("carousel_media") or [post])[:20]:
        if not isinstance(item, dict):
            continue
        images = item.get("image_versions2") or {}
        photo = best(images.get("candidates")) if isinstance(images, dict) else None
        video = best(item.get("video_versions"))
        if not video and allowed(item.get("video_url")):
            video = item["video_url"]
        if video:
            media.append(("video", video, photo))
        elif photo:
            media.append(("photo", photo, None))
    return caption if isinstance(caption, str) else "", media


class PostParser(HTMLParser):
    def __init__(self, path):
        super().__init__()
        self.target = code(path)
        self.script = False
        self.text = ""
        self.media = []

    def handle_starttag(self, tag, attrs):
        if tag == "script":
            self.script = dict(attrs).get("type") in ("application/json", "application/ld+json")

    def handle_endtag(self, tag):
        if tag == "script":
            self.script = False

    def handle_data(self, data):
        if not self.script or not self.target or self.target not in data:
            return
        try:
            stack = [json.loads(data)]
        except (ValueError, RecursionError):
            return
        while stack:
            node = stack.pop()
            if isinstance(node, list):
                stack.extend(node)
            elif isinstance(node, dict):
                link = node.get("url") or node.get("mainEntityOfPage")
                if isinstance(link, dict):
                    link = link.get("@id")
                if isinstance(link, str) and code(link.split("?")[0]) == self.target and node.get("@type") in (
                        "SocialMediaPosting", "DiscussionForumPosting", "VideoObject"):
                    text = node.get("articleBody") or node.get("description")
                    if isinstance(text, str) and not self.text:
                        self.text = text
                    video = node.get("video") or node
                    if isinstance(video, dict) and allowed(video.get("contentUrl")) and not score(self.media)[0]:
                        thumb = video.get("thumbnailUrl")
                        self.media = [("video", video["contentUrl"], thumb if allowed(thumb) else None)]
                if node.get("code") == self.target or node.get("shortcode") == self.target:
                    try:
                        text, media = extract(node)
                    except (TypeError, ValueError):
                        continue
                    self.text = max(self.text, text, key=len)
                    if score(media) > score(self.media):
                        self.media = media
                stack.extend(node.values())


def score(items):
    return (any(i[0] == "video" for i in items), len(items))


def content(tags):
    text = (tags.get("_text") or tags.get("og:description") or tags.get("twitter:description") or "").strip()
    media = tags.get("_media") or []
    images = [i for i in (tags.get("_images") or [tags.get("og:image") or tags.get("twitter:image")]) if allowed(i)]
    video = next((tags[k] for k in ("og:video:secure_url", "og:video:url", "og:video")
                  if allowed(tags.get(k))), None)
    if video and not score(media)[0] and len(media) <= 1:
        return text, [("video", video, images[0] if images else None)]
    if media:
        if images and len(media) == 1 and media[0][0] == "video" and not media[0][2]:
            media = [("video", media[0][1], images[0])]
        return text, media
    return text, [("photo", i, None) for i in dict.fromkeys(images)]


def canonical(url):
    p = urlsplit(url)
    host = p.netloc.lower().removeprefix("www.")
    if host in ("threads.com", "threads.net") and re.fullmatch(
            r"/(?:@[\w.]+/post|t|post)/[\w-]+/?", p.path, re.ASCII):
        return "https://www." + host + p.path.rstrip("/")


async def btch_media(url):
    import asyncio
    import logging
    import os
    from pathlib import Path

    link = canonical(url)
    if not link or os.getenv("BTCH_THREADS") != "1":
        return None
    try:
        proc = await asyncio.create_subprocess_exec(
            "node", str(Path(__file__).with_name("threads.cjs")), link,
            env={k: os.environ[k] for k in ("PATH", "HOME", "TMPDIR", "NODE_USE_ENV_PROXY", "NODE_EXTRA_CA_CERTS", "HTTPS_PROXY", "HTTP_PROXY", "NO_PROXY") if k in os.environ},
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        try:
            out, _ = await asyncio.wait_for(proc.communicate(), 12)
            if proc.returncode:
                logging.warning("btch Threads: exit %s", proc.returncode)
                return None
            item = json.loads(out.splitlines()[-1])
            if not isinstance(item, dict):
                return None
            image = item.get("image") if allowed(item.get("image")) else None
            if allowed(item.get("video")):
                return ("video", item["video"], image)
            if image and item.get("type") == "image":
                return ("photo", image, None)
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
    except (OSError, TimeoutError, ValueError, IndexError) as exc:
        logging.warning("btch Threads: %s", type(exc).__name__)
    return None


def combine(page, extra):
    if not extra:
        return page
    body, media = content(page)
    if len(media) > 1 and extra[0] == "video" and not score(media)[0]:
        return {**page, "_media": [extra] + [i for i in media if i[1] != extra[2]][:19]}
    if len(media) == 1 and media[0][0] == "video" and not media[0][2] and extra[0] == "photo":
        return {**page, "_media": [("video", media[0][1], extra[1])]}
    if len(media) > 1 or (media and media[0][0] == "video" and extra[0] == "photo"):
        return page
    if extra[0] == "video" and not extra[2] and media:
        cover = media[0][1] if media[0][0] == "photo" else media[0][2]
        extra = ("video", extra[1], cover)
    if extra[0] == "photo" and media:
        return page
    return {**page, "_text": body, "_media": [extra], "_fallback": media}
