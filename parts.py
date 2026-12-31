"""Stream sequential split volumes without a second multi-GB copy."""
import asyncio
import logging
import uuid
from aiogram.types import InputFile
from aiogram.exceptions import TelegramRetryAfter


class Volume(InputFile):
    def __init__(self, path, name, offset, length):
        super().__init__(filename=name, chunk_size=256 * 1024)
        self.path = path
        self.offset = offset
        self.length = length

    async def read(self, bot):
        remaining = self.length
        with self.path.open("rb") as stream:
            stream.seek(self.offset)
            while remaining:
                chunk = await asyncio.to_thread(stream.read, min(self.chunk_size, remaining))
                if not chunk:
                    raise IOError("Incomplete source file")
                remaining -= len(chunk)
                yield chunk


async def send(bot, edit, chat, status, path, size, limit, timeout):
    total = (size + limit - 1) // limit
    stem = f"QazLoad-{uuid.uuid4().hex[:10]}{path.suffix[:10]}"
    for i in range(total):
        name = f"{stem}.{i+1:03d}"
        volume = Volume(path, name, i * limit, min(limit, size - i * limit))
        try:
            for attempt in range(2):
                try:
                    await bot.send_document(chat_id=chat, document=volume,
                        caption=f"{path.name[:200]} · {i+1}/{total}", parse_mode=None,
                        request_timeout=timeout, disable_content_type_detection=True)
                    break
                except TelegramRetryAfter as exc:
                    if attempt:
                        raise
                    await asyncio.sleep(exc.retry_after + 1)
        except Exception:
            logging.exception("Volume %d/%d failed", i+1, total)
            await edit(chat, status, f"{i+1}/{total} бөлігінің жеткізілгені расталмады. Жіберу тоқтады.")
            return False
    await edit(chat, status, f"✅ {total} бөлік жіберілді. Барлығын бір бумаға сақта. "
               "7-Zip арқылы .001 файлын ашып, бөліктерді біріктір.")
    return True
