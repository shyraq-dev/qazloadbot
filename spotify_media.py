"""Spotify public metadata only. Never request audio previews."""
import json
import re
from urllib.parse import urlsplit

import aiohttp


def parse_embed(page):
    tag = re.search(r'<script[^>]*id="__NEXT_DATA__"[^>]*>(.*?)</script>', page, re.S)
    if not tag:
        return {}
    item = json.loads(tag[1])["props"]["pageProps"]["state"]["data"]["entity"]
    by = ", ".join(a["name"] for a in item.get("artists") or []) or item.get("subtitle")
    title = item["title"] + (" — " + by if by else "")
    images = (item.get("visualIdentity") or {}).get("image") or (item.get("coverArt") or {}).get("sources") or []
    cover = max(images, key=lambda i: i.get("maxWidth") or i.get("width") or 0, default={}).get("url")
    tracks = []
    for row in item.get("trackList") or []:
        match = re.fullmatch(r"spotify:track:([A-Za-z0-9]{22})", row.get("uri") or "")
        if match:
            tracks.append((match[1], row.get("title") or "", row.get("subtitle") or ""))
    return {"og:title":title, "og:image":cover or "", "_tracks":tracks}


async def embed(session, url):
    match = re.fullmatch(r"/(?:intl-[a-z]+/)?(track|album|playlist)/([A-Za-z0-9]{22})/?", urlsplit(url).path)
    if match:
        try:
            async with session.get("https://open.spotify.com/embed/" + "/".join(match.groups()),
                                   allow_redirects=False) as res:
                res.raise_for_status()
                return parse_embed(await res.text())
        except (aiohttp.ClientError, TimeoutError, KeyError, ValueError, TypeError, AttributeError):
            pass
    return {}
