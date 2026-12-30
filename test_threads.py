import json
import unittest
from unittest.mock import AsyncMock, patch
from aiogram.exceptions import TelegramBadRequest
from aiogram.methods import SendPhoto
from platforms import handle_platform
from threads_post import PostParser, content

IMAGE = "https://a.cdninstagram.com/a.jpg"
VIDEO = "https://b.fbcdn.net/a.mp4"
URL = "https://www.threads.com/@a/post/ABC"


class Threads(unittest.IsolatedAsyncioTestCase):
    async def test_mixed(self):
        parser = PostParser("/@a/post/ABC")
        data = [{"code":"XYZ","caption":{"text":"Other"}},
                {"code":"ABC","caption":{"text":"А & Б"},"carousel_media":[
                    {"image_versions2":{"candidates":[{"url": IMAGE}]}},
                    {"video_versions":[{"url": VIDEO}]}]}]
        parser.feed('<script type="application/json">' + json.dumps(data) + '</script>')
        self.assertEqual(parser.text, "А & Б")
        client, send = AsyncMock(), AsyncMock()
        with patch("platforms.metadata", return_value={"_media": parser.media, "_text":parser.text}):
            await handle_platform(client, send, "1", URL)
        self.assertEqual(send.call_args.args[1], "А &amp; Б")
        client.send_document.assert_not_awaited()
        client.send_photo.assert_awaited_once()
        client.send_video.assert_awaited_once()

    async def test_text_only(self):
        client, send = AsyncMock(), AsyncMock()
        with patch("platforms.metadata", return_value={"og:description":"Жазба"}):
            await handle_platform(client, send, "1", "https://threads.net/t/ABC")
        client.send_document.assert_not_awaited()
        send.assert_awaited_once()
        client.send_photo.assert_not_awaited()

    async def test_continue_on_failure(self):
        client, send = AsyncMock(), AsyncMock()
        client.send_photo.side_effect = [TelegramBadRequest(method=SendPhoto(chat_id=1, photo=IMAGE),message="bad"), None]
        with patch("platforms.metadata", return_value={"_images":[IMAGE, IMAGE+"2"]}), \
                patch("platforms.aiohttp.ClientSession",side_effect=TimeoutError):
            await handle_platform(client, send, "1", URL)
        self.assertEqual(client.send_photo.await_count, 2)

    def test_untrusted(self):
        self.assertEqual(content({"og:video":"https://a.fbcdn.net.fake.org/file"}), ("", []))

    async def test_alternate_host(self):
        client, send = AsyncMock(), AsyncMock()
        with patch("platforms.metadata", side_effect=[{}, {"og:video": VIDEO}]) as fetch:
            await handle_platform(client, send, "1", URL + "?x=123")
            self.assertEqual(fetch.call_args.args[1], "https://www.threads.net/@a/post/ABC")
        client.send_video.assert_awaited_once()

    async def test_video_after_cover(self):
        client, send = AsyncMock(), AsyncMock()
        with patch("platforms.metadata", side_effect=[{"og:image":IMAGE,"og:description":"Тест"}, {"og:video":VIDEO}]):
            await handle_platform(client, send, "1", URL)
        client.send_video.assert_awaited_once()
        client.send_photo.assert_not_awaited()
        client.send_document.assert_not_awaited()
        send.assert_awaited_once()

    async def test_video_file_retry(self):
        from unittest.mock import MagicMock
        from aiogram.methods import SendVideo
        from platforms import deliver_thread
        from types import SimpleNamespace as NS
        async def blocks(n):
            yield b"\x00\x00\x00\x18ftypisomtest"
        client = AsyncMock()
        client.send_video.side_effect = [TelegramBadRequest(method=SendVideo(chat_id=1, video=VIDEO),message="bad"), None]
        with patch("platforms.aiohttp.ClientSession") as session:
            http = MagicMock()
            session.return_value.__aenter__.return_value = http
            http.get.return_value.__aenter__.return_value = NS(status=200, content_length=None,
                content=NS(iter_chunked=blocks), raise_for_status=lambda:None)
            await deliver_thread(client, "1", "video", VIDEO+"?x=%2F", None)
            self.assertTrue(str(http.get.call_args.args[0]).endswith("?x=%2F"))
        self.assertEqual(client.send_video.await_count, 2)
        self.assertTrue(client.send_video.call_args.kwargs["supports_streaming"])

    async def test_redirect_preserves_post(self):
        client, send = AsyncMock(), AsyncMock()
        page = {"_path":"/@a/post/ABC", "og:description":"Жазба", "og:image":IMAGE}
        with patch("platforms.resolve_share", return_value=None), patch("platforms.metadata", side_effect=[page, RuntimeError()]), \
                patch("platforms.btch_media", side_effect=RuntimeError()):
            await handle_platform(client, send, "1", "https://threads.com/share/abc")
        client.send_photo.assert_awaited_once()
        self.assertEqual(send.call_args.args[1], "Жазба")
        client.send_document.assert_not_awaited()

    async def test_video_failure_keeps_photo_and_text(self):
        client, send = AsyncMock(), AsyncMock()
        with patch("platforms.metadata", side_effect=[{"og:image":IMAGE,"og:description":"Жазба"}, {"og:video":VIDEO}]), \
                patch("platforms.deliver_thread", side_effect=[ValueError(),None]) as deliver:
            await handle_platform(client, send, "1", URL)
        self.assertEqual([c.args[2:4] for c in deliver.await_args_list], [("video",VIDEO),("photo",IMAGE)])
        self.assertEqual(send.await_args_list[0].args[1], "Жазба")

    def test_video_jsonld(self):
        parser = PostParser("/@a/post/ABC")
        parser.feed('<script type="application/ld+json">' + json.dumps({
            "@type":"SocialMediaPosting","url":URL,"articleBody":"Мәтін",
            "video":{"contentUrl":VIDEO,"thumbnailUrl":IMAGE}}) + '</script>')
        self.assertEqual(parser.media, [("video", VIDEO, IMAGE)])
        self.assertEqual(parser.text, "Мәтін")

    async def test_share_resolves_before_provider(self):
        from unittest.mock import MagicMock
        from types import SimpleNamespace
        client, send = AsyncMock(), AsyncMock()
        with patch("platforms.aiohttp.ClientSession") as session, \
                patch("platforms.metadata", return_value={"og:image":IMAGE,"og:description":"Жазба"}), \
                patch("platforms.btch_media", return_value=("video", VIDEO, None)) as provider:
            http = MagicMock()
            session.return_value.__aenter__.return_value = http
            http.get.return_value.__aenter__.return_value = SimpleNamespace(
                status=302, headers={"Location":URL+"?xmt=secret&slof=1"})
            await handle_platform(client, send, "1", "https://www.threads.com/share/example")
            provider.assert_awaited_once_with(URL)
            client.send_video.assert_awaited_once()
            client.send_photo.assert_not_awaited()
            client.send_document.assert_not_awaited()
            self.assertEqual(send.call_args.args[1], "Жазба")

    async def test_seven_images_no_avatar(self):
        from threads_post import EmbedAlbum
        parser = EmbedAlbum()
        links = [IMAGE + str(n) for n in range(7)]
        parser.feed('<div class="AvatarContainer"><img src="'+IMAGE+'"></div>'
                    '<div class="MediaScrollContainerFull MediaScrollContainer">' +
                    ''.join('<div><img src="'+src+'"></div>' for src in links) + '</div>')
        client, send = AsyncMock(), AsyncMock()
        page = {"_public_html":True, "_path":"/@a/post/ABC", "og:image":links[0]}
        embed = {"_path":"/@a/post/ABC/embed", "_album":parser.items}
        with patch("platforms.metadata", side_effect=[page, page, embed]), \
                patch("platforms.btch_media", return_value=("photo", links[0], None)):
            await handle_platform(client, send, "1", URL)
        client.send_media_group.assert_awaited_once()
        self.assertEqual([m.media for m in client.send_media_group.call_args.kwargs["media"]], links)
        client.send_photo.assert_not_awaited()
        send.assert_not_awaited()

    async def test_album_batches(self):
        from platforms import send_photo_album
        client = AsyncMock()
        photos = [("photo", IMAGE + str(i), None) for i in range(11)]
        self.assertEqual(await send_photo_album(client, "1", photos), ([], 0))
        self.assertEqual([len(c.kwargs["media"]) for c in client.send_media_group.await_args_list], [9,2])

    async def test_rejected_album(self):
        from platforms import send_photo_album
        client = AsyncMock()
        client.send_media_group.side_effect = TelegramBadRequest(method=SendPhoto(chat_id=1,photo=IMAGE),message="rejected")
        photos = [("photo",IMAGE,None), ("photo",IMAGE+"2",None)]
        self.assertEqual(await send_photo_album(client, "1", photos), (photos, 0))
