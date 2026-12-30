import json
import os
import shutil
import subprocess
import tempfile
import unittest
import zipfile
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch
import audio_import as lib


class Library(unittest.IsolatedAsyncioTestCase):
    def test_invalid_archive(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/"test.zip"
            with zipfile.ZipFile(path, "w") as z:
                for i in range(21):
                    z.writestr(str(i), b"")
            with self.assertRaises(ValueError):
                lib.unpack(path)

    @unittest.skipUnless(shutil.which("ffmpeg") and shutil.which("ffprobe"), "FFmpeg required")
    async def test_import(self):
        with tempfile.TemporaryDirectory() as folder:
            src = Path(folder)/"tone.wav"
            db = folder+"/db"
            subprocess.run(["ffmpeg","-loglevel","error","-f","lavfi","-i","sine=duration=2",str(src)],check=True)
            art = subprocess.check_output(["ffmpeg","-loglevel","error","-f","lavfi","-i",
                "color=blue:s=64x64","-frames:v","1","-threads","1","-f","image2","-c:v","png","-"])
            def download(item,destination,timeout):
                with zipfile.ZipFile(destination,"w") as z:
                    z.write(src,"suno-s-A.wav")
                    z.write(src,"spotify-track-B.wav")
                    z.writestr("../unexpected.txt","ignored")
            client = AsyncMock()
            client.download.side_effect = download
            client.send_audio.return_value = NS(audio=NS(file_id="song"))
            client.send_photo.return_value = NS(photo=[NS(file_id="picture")])
            results = []
            def inspect(chat_id,audio,request_timeout):
                results.append(json.loads(subprocess.check_output(["ffprobe","-v","error","-show_format",
                    "-show_streams","-of","json",audio.path])))
                return NS(audio=NS(file_id="song"))
            client.send_audio.side_effect = inspect
            with patch.dict(os.environ, LIBRARY_FORMAT="mp3"), patch.object(lib,"metadata",
                    return_value={"og:title":"Example — Singer","og:image":"img"}), patch.object(lib,
                    "download_cover",return_value=NS(data=art,filename="art.png")):
                report = await lib.import_zip(client,db,1,NS(file_size=100),lib.MAX)
            self.assertIn("2/3",report)
            self.assertEqual(len(results),2)
            for out in results:
                self.assertGreater(float(out["format"]["duration"]),1.9)
                self.assertEqual(out["streams"][1]["disposition"]["attached_pic"],1)
            self.assertTrue(any(r["format"]["tags"].get("artist")=="Singer" for r in results))
            url = "https://suno.com/s/A"
            self.assertEqual(dict(await lib.personal_audio(db,1,url,many=True)),{"audio":"song","photo":"picture"})
            self.assertFalse(await lib.personal_audio(db,2,url,many=True))
            client.send_document.return_value = NS(document=NS(file_id="wave"))
            with patch.dict(os.environ, LIBRARY_FORMAT="wav"), patch.object(lib,"metadata",return_value={}):
                await lib.publish(client,db,2,url,src,lib.MAX)
            self.assertEqual(await lib.personal_audio(db,2,url),("document","wave"))
