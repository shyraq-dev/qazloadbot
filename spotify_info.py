"""Optional Spotify metadata providers. No audio retrieval."""
import asyncio
import json
import os
import re
import sys
from urllib.parse import urlsplit


def lookup(provider, url):
    auth = (os.environ["SPOTIFY_CLIENT_ID"], os.environ["SPOTIFY_CLIENT_SECRET"])
    if provider == "spotdl":
        from spotdl.utils.spotify import SpotifyClient
        from spotdl.types.song import Song
        SpotifyClient.init(*auth, use_official_api=True, max_retries=1)
        song = Song.from_url(url)
        return {"og:title": song.display_name, "og:image": song.cover_url or ""}
    from savify.spotify import Spotify
    track = Spotify(auth).link(url)[0]
    return {"og:title": ", ".join(track.artist_names) + " – " + track.name,
            "og:image": track.cover_art_url or ""}


async def track_info(url):
    p = urlsplit(url)
    match = re.fullmatch(r"/(?:intl-[a-z]+/)?track/([A-Za-z0-9]{22})/?", p.path)
    if not match or p.hostname != "open.spotify.com":
        return
    env = {k: os.environ[k] for k in ("SPOTIFY_CLIENT_ID", "SPOTIFY_CLIENT_SECRET", "PATH", "HOME", "TMPDIR")
           if os.getenv(k)}
    if not all(k in env for k in ("SPOTIFY_CLIENT_ID", "SPOTIFY_CLIENT_SECRET")):
        return
    for name in ("spotdl", "savify"):
        python = os.getenv(name.upper() + "_PYTHON")
        if not python:
            continue
        try:
            proc = await asyncio.create_subprocess_exec(
                python, __file__, name, "https://open.spotify.com/track/" + match[1],
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL, env=env)
            try:
                out, _ = await asyncio.wait_for(proc.communicate(), 10)
                if not proc.returncode:
                    return json.loads(out.splitlines()[-1])
            finally:
                if proc.returncode is None:
                    proc.kill()
                    await proc.wait()
        except (OSError, TimeoutError, ValueError, IndexError):
            continue


if __name__ == "__main__":
    print(json.dumps(lookup(*sys.argv[1:])))
