"""Bounded concurrent requests over the existing authorized Telethon session."""
import asyncio
import logging
import secrets
import time

PART = 512 * 1024


async def upload(client, path, workers=4):
    from telethon.tl.functions.upload import SaveBigFilePartRequest
    from telethon.tl.types import InputFileBig

    size = path.stat().st_size
    started = last = time.monotonic()
    count = (size + PART - 1) // PART
    if size <= 10 * 1024**2 or workers <= 1:
        result = await client.upload_file(str(path), file_size=size, part_size_kb=512)
    else:
        token = secrets.randbits(63)
        done = 0
        indices = iter(range(count))

        async def worker():
            nonlocal done, last
            with path.open("rb") as stream:
                for index in indices:
                    stream.seek(index * PART)
                    block = await asyncio.to_thread(stream.read, PART)
                    if len(block) != min(PART, size - index * PART):
                        raise IOError("Файл көлемі өзгерді")
                    if not await client(SaveBigFilePartRequest(token, index, count, block)):
                        raise IOError("Telegram бөлікті қабылдамады")
                    done += len(block)
                    now = time.monotonic()
                    if now - last >= 5:
                        logging.info("Telethon %.1f%%", done * 100 / size)
                        last = now

        tasks = [asyncio.create_task(worker()) for _ in range(min(workers, 8, count))]
        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        result = InputFileBig(token, count, path.name)
    elapsed = max(0.001, time.monotonic() - started)
    logging.info("Telethon %.2f с, %.2f MiB/s", elapsed, size / 1048576 / elapsed)
    return result
