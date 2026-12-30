import os
import tempfile
import unittest
import sqlite3
from pathlib import Path
from unittest.mock import AsyncMock, patch
from types import SimpleNamespace as NS
os.environ["BOT_TOKEN"] = "123:test"
import bot
from spotify_media import match_episode, episode_url


class SpotifyMedia(unittest.IsolatedAsyncioTestCase):
    async def test_private_bundle(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(bot,"DB_PATH",tmp+"/db"), \
                patch.object(bot,"safe_send_message",AsyncMock()) as send, patch.object(bot,"bot",AsyncMock()) as client:
            url="https://open.spotify.com/track/abc"
            m=NS(chat=NS(id=1,type="private"),from_user=NS(id=1),sender_chat=None,text=None,caption=url)
            for kind in ("audio","video","animation"):
                setattr(m,kind,NS(file_id=kind))
                await bot.handle_message(m)
                setattr(m,kind,None)
            m.text="/lyrics "+url+"\n<мәтін>"
            await bot.handle_message(m)
            m.text=url
            await bot.handle_message(m)
            for kind in ("audio","video","animation"):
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

    def test_match(self):
        row=dict(kind="podcast-episode", episodeContentType="audio", trackName="Hello",episodeUrl="https://example.org/a.mp3")
        self.assertEqual(match_episode("Hello",[row]),row)
        self.assertIsNone(match_episode("Hello",[row,dict(row,episodeUrl="https://example.org/b.mp3")]))
        self.assertIsNone(match_episode("Hello",[dict(row,genres=[{"name":"Music"}])]))
        self.assertTrue(episode_url("https://open.spotify.com/episode/abc"))
