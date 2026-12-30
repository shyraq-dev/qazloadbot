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
        if video:
            media.append(("video", video, photo))
        elif photo and item.get("media_type") != 2:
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
            self.script = dict(attrs).get("type") == "application/json"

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
                if node.get("code") == self.target or node.get("shortcode") == self.target:
                    try:
                        text, media = extract(node)
                    except (TypeError, ValueError):
                        continue
                    self.text = max(self.text, text, key=len)
                    if len(media) > len(self.media):
                        self.media = media
                stack.extend(node.values())


def content(tags):
    text = (tags.get("_text") or tags.get("og:description") or tags.get("twitter:description") or "").strip()
    if tags.get("_media"):
        return text, tags["_media"]
    images = [i for i in (tags.get("_images") or [tags.get("og:image") or tags.get("twitter:image")]) if allowed(i)]
    video = next((tags[k] for k in ("og:video:secure_url", "og:video:url", "og:video")
                  if allowed(tags.get(k))), None)
    if video:
        return text, [("video", video, images[0] if images else None)]
    return text, [("photo", i, None) for i in dict.fromkeys(images)]
