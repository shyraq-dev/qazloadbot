import os
import tempfile
import unittest
import sqlite3
from pathlib import Path
from unittest.mock import AsyncMock, patch
from types import SimpleNamespace as NS
os.environ["BOT_TOKEN"] = "123:test"
import bot
from spotify_media import parse_embed
from platforms import send_collection


class SpotifyMedia(unittest.IsolatedAsyncioTestCase):
    async def test_private_bundle(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(bot,"DB_PATH",tmp+"/db"), \
                patch.object(bot,"safe_send_message",AsyncMock()) as send, patch.object(bot,"bot",AsyncMock()) as client:
            url="https://open.spotify.com/track/abc"
            m=NS(chat=NS(id=1,type="private"),from_user=NS(id=1),sender_chat=None,text=None,caption=url)
            for kind in ("audio","video"):
                setattr(m,kind,NS(file_id=kind))
                await bot.handle_message(m)
                setattr(m,kind,None)
            m.text=url+"\n<мәтін>"
            await bot.handle_message(m)
            m.text=url
            await bot.handle_message(m)
            for kind in ("audio","video"):
                getattr(client,"send_"+kind).assert_awaited_once()
            self.assertEqual(send.call_args.args[1],"&lt;мәтін&gt;")
            self.assertFalse(await bot.personal_audio(bot.DB_PATH,2,url,many=True))
            await bot.personal_audio(bot.DB_PATH,1,url,remove=True)
            self.assertFalse(await bot.personal_audio(bot.DB_PATH,1,url,many=True))

    async def test_old_database(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=tmp+"/db"
            url="https://open.spotify.com/track/abc"
            db=sqlite3.connect(path)
            db.execute("CREATE TABLE personal_audio(owner INTEGER,link TEXT,kind TEXT,file_id TEXT)")
            db.execute("INSERT INTO personal_audio VALUES(1,?,'audio','old')",(bot.music_key(url),))
            db.commit()
            db.close()
            await bot.personal_audio(path,1,url,("photo","new"))
            self.assertEqual(await bot.personal_audio(path,1,url,many=True),[("photo","new"),("audio","old")])

    async def test_collection(self):
        with tempfile.TemporaryDirectory() as tmp:
            db=tmp+"/db"
            track="a"*22
            url="https://open.spotify.com/track/"+track
            for owner in (1,2):
                await bot.personal_audio(db,owner,url,("audio",str(owner)))
            client,send=AsyncMock(),AsyncMock()
            await send_collection(client,send,"1",[(track,"A & B","C")]*2,(db,1))
            client.send_audio.assert_awaited_once_with(chat_id="1",audio="1")
            self.assertIn("A &amp; B",send.call_args.args[1])
            await send_collection(client,send,"-10",[(track,"A","B")],None)
            client.send_audio.assert_awaited_once()

    def test_embed(self):
        import json
        track="a"*22
        item={"title":"Set","subtitle":"Artist","trackList":[{"uri":"spotify:track:"+track,"title":"Song"}]}
        page=json.dumps({"props":{"pageProps":{"state":{"data":{"entity":item}}}}})
        result=parse_embed('<script id="__NEXT_DATA__">'+page+'</script>')
        self.assertEqual(result["_tracks"],[(track,"Song","")])


class CoverDelivery(unittest.IsolatedAsyncioTestCase):
    async def test_upload_cover_as_document(self):
        from platforms import handle_platform, BufferedInputFile
        for url, cover in [
            ("https://open.spotify.com/track/abc", "https://i.scdn.co/image/abc"),
            ("https://suno.com/s/abc", "https://cdn1.suno.ai/abc.jpg"),
        ]:
            client = AsyncMock()
            file = BufferedInputFile(b"image", "cover.jpg")
            with patch("platforms.metadata", return_value={"og:image": cover}), \
                    patch("platforms.download_cover", return_value=file):
                await handle_platform(client, AsyncMock(), 1, url)
            self.assertIs(client.send_document.await_args.kwargs["document"], file)
            client.send_photo.assert_not_awaited()

    async def test_private_import_by_filename(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(bot, "DB_PATH", tmp+"/db"), \
                patch.object(bot, "bot", AsyncMock()) as client, patch.object(bot, "safe_send_message", AsyncMock()):
            for tag, url in [("suno-s", "https://suno.com/s/"),
                             ("spotify-track", "https://open.spotify.com/track/")]:
                m = NS(chat=NS(id=7,type="private"),from_user=NS(id=7),sender_chat=None,
                       text=None,caption=None,audio=NS(file_name=f"Song - {tag}-abc.mp3",file_id=tag))
                await bot.handle_message(m)
                m.audio = None
                m.text = url+"abc?si=test"
                await bot.handle_message(m)
                client.send_audio.assert_awaited_once_with(chat_id="7",audio=tag)
                client.send_audio.reset_mock()
                self.assertFalse(await bot.personal_audio(bot.DB_PATH,8,m.text,many=True))
