"""Fast Telegram video & PDF streaming with dedicated MTProto sender connections
and HMAC-SHA256 signed URL authorization for NotesCarrier.

Architecture inspired by the connection-management approach in
https://github.com/AbhishekVerma128/myrepo/tree/main/WebStreamer/utils

Uses private Telethon 1.x APIs; test when upgrading Telethon.
"""
from __future__ import annotations

import asyncio
import copy
import hashlib
import hmac
import logging
import os
import re
import time
from collections import OrderedDict
from contextlib import asynccontextmanager
from dataclasses import dataclass

from dotenv import load_dotenv
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response, StreamingResponse
from telethon import TelegramClient, utils
from telethon.crypto import AuthKey
from telethon.errors import DcIdInvalidError, RPCError
from telethon.network import MTProtoSender
from telethon.sessions import StringSession
from telethon.tl.alltlobjects import LAYER
from telethon.tl.functions import InvokeWithLayerRequest
from telethon.tl.functions.auth import ExportAuthorizationRequest, ImportAuthorizationRequest
from telethon.tl.functions.upload import GetFileRequest

load_dotenv()
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("fast-telegram-stream")

API_ID = int(os.environ["TG_API_ID"])
API_HASH = os.environ["TG_API_HASH"]
SESSION_STRING = os.getenv("TG_SESSION_STRING", "").strip()
SESSION_PATH = os.getenv("TG_SESSION", "stream_session")
HOST = os.getenv("HOST", "0.0.0.0")
PORT = int(os.getenv("PORT", "8000"))
CHUNK_SIZE = 512 * 1024  # GetFileRequest limit: 512 KiB, aligned to 4096 bytes.
PARALLEL_WORKERS = max(1, min(8, int(os.getenv("PARALLEL_WORKERS", "4"))))
MAX_DC_CONNECTIONS = max(1, min(12, int(os.getenv("MAX_DC_CONNECTIONS", "4"))))
MAX_STREAMS = max(1, int(os.getenv("MAX_CONCURRENT_STREAMS", "5")))
DOWNLOAD_TIMEOUT = max(5.0, float(os.getenv("DOWNLOAD_TIMEOUT", "30")))
METADATA_TTL = max(5, int(os.getenv("METADATA_TTL", "300")))
METADATA_MAX = max(1, int(os.getenv("METADATA_MAX", "256")))
ALLOWED_ORIGINS = [
    s.strip()
    for s in os.getenv("ALLOWED_ORIGINS", "https://notescarrier.cc,https://notescarrier.in").split(",")
    if s.strip()
]

# Shared signing secret (MUST match STREAM_SIGNING_SECRET in PHP /backend/.env)
STREAM_SIGNING_SECRET = os.getenv("STREAM_SIGNING_SECRET", "").strip().encode("utf-8")
REQUIRE_SIGNED_STREAMS = os.getenv("REQUIRE_SIGNED_STREAMS", "true").strip().lower() != "false"


def verify_stream_signature(
    channel_id: int,
    message_id: int,
    uid: int | None = Query(default=None),
    lid: int | None = Query(default=None),
    exp: int | None = Query(default=None),
    sig: str | None = Query(default=None),
) -> None:
    """Verifies short-lived HMAC-SHA256 query signature issued by PHP /api/lectures/stream.php."""
    if not REQUIRE_SIGNED_STREAMS:
        return
    if len(STREAM_SIGNING_SECRET) < 32:
        raise HTTPException(status_code=500, detail="STREAM_SIGNING_SECRET is not configured on streamer")
    if uid is None or lid is None or exp is None or not sig:
        raise HTTPException(status_code=403, detail="Signed stream parameters required")
    if exp < int(time.time()):
        raise HTTPException(status_code=403, detail="Stream link expired")

    payload = f"{channel_id}:{message_id}:{uid}:{lid}:{exp}".encode("ascii")
    expected_sig = hmac.new(STREAM_SIGNING_SECRET, payload, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected_sig, sig):
        raise HTTPException(status_code=403, detail="Invalid stream signature")


@dataclass
class MediaInfo:
    message: object
    dc_id: int
    location: object
    size: int
    mime: str
    file_id: int


@dataclass
class SenderEntry:
    sender: MTProtoSender
    busy: bool = False
    broken: bool = False


class SenderPool:
    """Pool of dedicated MTProtoSender connections for one media data centre."""

    def __init__(self, client: TelegramClient, dc_id: int):
        self.client = client
        self.dc_id = dc_id
        self._auth_key: AuthKey | None = (
            client.session.auth_key if dc_id == client.session.dc_id else None
        )
        self._bootstrap_lock = asyncio.Lock()
        self._cv = asyncio.Condition()
        self._entries: list[SenderEntry] = []
        self._opening = 0
        self._dc = None
        self._closed = False

    async def _connect_sender(self) -> SenderEntry:
        if self._dc is None:
            self._dc = await self.client._get_dc(self.dc_id)
        sender = MTProtoSender(self._auth_key, loggers=self.client._log)
        try:
            transport = self.client._connection(
                self._dc.ip_address,
                self._dc.port,
                self._dc.id,
                loggers=self.client._log,
                proxy=self.client._proxy,
            )
            await sender.connect(transport)
            if self._auth_key is None:
                try:
                    exported = await self.client(ExportAuthorizationRequest(self.dc_id))
                except DcIdInvalidError:
                    # Same DC, reuse the main client's authorization key.
                    sender.auth_key = self.client.session.auth_key
                else:
                    init = copy.copy(self.client._init_request)
                    init.query = ImportAuthorizationRequest(exported.id, exported.bytes)
                    await sender.send(InvokeWithLayerRequest(LAYER, init))
                self._auth_key = sender.auth_key
            log.info("MTProto connection ready for media DC %d", self.dc_id)
            return SenderEntry(sender)
        except BaseException:
            await sender.disconnect()
            raise

    async def _new_entry(self) -> SenderEntry:
        if self._auth_key is None:
            async with self._bootstrap_lock:
                if self._auth_key is None:
                    return await self._connect_sender()
        return await self._connect_sender()

    @asynccontextmanager
    async def acquire(self):
        must_create = False
        entry: SenderEntry | None = None
        async with self._cv:
            while True:
                if self._closed:
                    raise RuntimeError("Sender pool closed")
                entry = next((e for e in self._entries if not e.busy and not e.broken), None)
                if entry is not None:
                    entry.busy = True
                    break
                if len(self._entries) + self._opening < MAX_DC_CONNECTIONS:
                    self._opening += 1
                    must_create = True
                    break
                await self._cv.wait()

        if must_create:
            try:
                entry = await self._new_entry()
            except BaseException:
                async with self._cv:
                    self._opening -= 1
                    self._cv.notify_all()
                raise
            async with self._cv:
                self._opening -= 1
                if self._closed:
                    self._cv.notify_all()
                    await entry.sender.disconnect()
                    raise RuntimeError("Sender pool closed")
                entry.busy = True
                self._entries.append(entry)
                self._cv.notify_all()

        assert entry is not None
        try:
            yield entry
        finally:
            async with self._cv:
                entry.busy = False
                if entry.broken and entry in self._entries:
                    self._entries.remove(entry)
                self._cv.notify_all()
            if entry.broken:
                try:
                    await entry.sender.disconnect()
                except Exception:
                    log.exception("Failed to close broken Telegram sender")

    async def close(self):
        async with self._cv:
            self._closed = True
            entries = self._entries[:]
            self._entries.clear()
            self._cv.notify_all()
        await asyncio.gather(*(e.sender.disconnect() for e in entries), return_exceptions=True)

    @property
    def connections(self):
        return len(self._entries)


telegram: TelegramClient | None = None
pools: dict[int, SenderPool] = {}
cache: OrderedDict[tuple[int, int], tuple[float, MediaInfo]] = OrderedDict()
cache_lock: asyncio.Lock | None = None
stream_limit: asyncio.Semaphore | None = None
active_streams = 0
sent_bytes = 0


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global telegram, cache_lock, stream_limit
    telegram = TelegramClient(
        StringSession(SESSION_STRING) if SESSION_STRING else SESSION_PATH,
        API_ID,
        API_HASH,
        receive_updates=False,
        connection_retries=5,
        request_retries=3,
        retry_delay=1,
        auto_reconnect=True,
    )
    cache_lock = asyncio.Lock()
    stream_limit = asyncio.Semaphore(MAX_STREAMS)
    try:
        await telegram.connect()
        if not await telegram.is_user_authorized():
            raise RuntimeError("Telegram session not authorized; create a StringSession or login first")
        log.info(
            "Telegram connected; workers=%d sender/DC=%d max_streams=%d signed=%s",
            PARALLEL_WORKERS,
            MAX_DC_CONNECTIONS,
            MAX_STREAMS,
            REQUIRE_SIGNED_STREAMS,
        )
        yield
    finally:
        await asyncio.gather(*(p.close() for p in pools.values()), return_exceptions=True)
        pools.clear()
        cache.clear()
        if telegram:
            await telegram.disconnect()


app = FastAPI(title="Fast Telegram MTProto Video Streamer", lifespan=lifespan, docs_url=None, redoc_url=None)
app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_methods=["GET", "HEAD", "OPTIONS"],
    allow_headers=["Range", "Content-Type"],
    expose_headers=["Accept-Ranges", "Content-Length", "Content-Range", "Content-Type"],
)


def invalid_range(size: int):
    raise HTTPException(
        status_code=416,
        detail="Invalid byte range",
        headers={"Content-Range": f"bytes */{size}", "Accept-Ranges": "bytes"},
    )


def parse_range(header: str | None, size: int) -> tuple[int, int]:
    if size < 1:
        invalid_range(size)
    if not header:
        return 0, size - 1
    match = re.fullmatch(r"bytes=(\d*)-(\d*)", header.strip())
    if not match:
        invalid_range(size)
    first, last = match.groups()
    if not first and not last:
        invalid_range(size)
    if not first:
        n = int(last)
        if n < 1:
            invalid_range(size)
        return max(0, size - n), size - 1
    start = int(first)
    stop = min(int(last), size - 1) if last else size - 1
    if start >= size or stop < start:
        invalid_range(size)
    return start, stop


async def metadata(channel_id: int, message_id: int, refresh: bool = False) -> MediaInfo:
    assert telegram is not None and cache_lock is not None
    key = (channel_id, message_id)
    async with cache_lock:
        saved = cache.get(key)
        if saved and not refresh and time.monotonic() - saved[0] < METADATA_TTL:
            cache.move_to_end(key)
            return saved[1]
        try:
            msg = await telegram.get_messages(channel_id, ids=message_id)
        except ValueError:
            # Fresh StringSessions may not have a channel's access_hash cached yet.
            await telegram.get_dialogs()
            msg = await telegram.get_messages(channel_id, ids=message_id)
        doc = getattr(msg, "document", None)
        if not doc:
            raise HTTPException(status_code=404, detail="Telegram document not found")
        mime = (getattr(doc, "mime_type", None) or "application/octet-stream").lower()
        filename = (getattr(getattr(msg, "file", None), "name", None) or "").lower()
        is_video = mime.startswith("video/") or (
            mime == "application/octet-stream" and filename.endswith((".mp4", ".m4v", ".webm", ".mov"))
        )
        is_pdf = mime == "application/pdf" or filename.endswith(".pdf")
        if not (is_video or is_pdf):
            raise HTTPException(status_code=415, detail="Message is not a supported video or PDF")
        if mime == "application/octet-stream":
            if filename.endswith(".mp4"):
                mime = "video/mp4"
            elif filename.endswith(".pdf"):
                mime = "application/pdf"
        dc_id, location = utils.get_input_location(msg.media)
        result = MediaInfo(msg, dc_id, location, doc.size, mime, doc.id)
        cache[key] = (time.monotonic(), result)
        cache.move_to_end(key)
        while len(cache) > METADATA_MAX:
            cache.popitem(last=False)
        return result


def get_pool(dc_id: int) -> SenderPool:
    assert telegram is not None
    pool = pools.get(dc_id)
    if pool is None:
        pool = SenderPool(telegram, dc_id)
        pools[dc_id] = pool
    return pool


def expired_reference(exc: BaseException) -> bool:
    return isinstance(exc, RPCError) and "FILE_REFERENCE" in str(exc).upper()


async def stream_video(info: MediaInfo, channel_id: int, message_id: int, start: int, end: int):
    global sent_bytes, active_streams
    assert stream_limit is not None
    first_offset = (start // CHUNK_SIZE) * CHUNK_SIZE
    next_offset = first_offset
    current_offset = first_offset
    pending: dict[int, asyncio.Task] = {}
    refresh_lock = asyncio.Lock()
    current_info = info
    begin = time.perf_counter()
    sent = 0

    async def read_chunk(offset: int) -> bytes:
        nonlocal current_info
        expected = min(CHUNK_SIZE, info.size - offset)
        for attempt in range(3):
            snapshot = current_info
            try:
                pool = get_pool(snapshot.dc_id)
                async with pool.acquire() as entry:
                    request = GetFileRequest(snapshot.location, offset=offset, limit=CHUNK_SIZE)
                    try:
                        response = await asyncio.wait_for(entry.sender.send(request), timeout=DOWNLOAD_TIMEOUT)
                    except (OSError, ConnectionError, TimeoutError):
                        entry.broken = True
                        raise
                data = bytes(response.bytes)
                if len(data) != expected:
                    raise IOError(f"Incomplete Telegram chunk at {offset}: {len(data)} / {expected}")
                return data
            except asyncio.CancelledError:
                raise
            except RPCError as exc:
                if not expired_reference(exc) or attempt == 2:
                    raise
                async with refresh_lock:
                    if snapshot is current_info:
                        replacement = await metadata(channel_id, message_id, refresh=True)
                        if replacement.file_id != info.file_id or replacement.size != info.size:
                            raise IOError("Telegram media changed while streaming")
                        current_info = replacement
                log.warning("Refreshed expired Telegram media reference for %d/%d", channel_id, message_id)
            except (OSError, ConnectionError, TimeoutError) as exc:
                if attempt == 2:
                    raise
                log.warning("Retrying chunk %d after attempt %d: %s", offset, attempt + 1, exc)
                await asyncio.sleep(0.3 * (attempt + 1))
        raise IOError(f"Unable to fetch chunk at {offset}")

    async with stream_limit:
        active_streams += 1
        try:
            for _ in range(PARALLEL_WORKERS):
                if next_offset > end:
                    break
                pending[next_offset] = asyncio.create_task(read_chunk(next_offset))
                next_offset += CHUNK_SIZE
            while current_offset <= end:
                data = await pending.pop(current_offset)
                # Keep a fixed-size prefetch window; do not download the entire video.
                if next_offset <= end:
                    pending[next_offset] = asyncio.create_task(read_chunk(next_offset))
                    next_offset += CHUNK_SIZE
                left = max(0, start - current_offset)
                right = min(len(data), end - current_offset + 1)
                payload = data[left:right]
                if payload:
                    sent += len(payload)
                    sent_bytes += len(payload)
                    yield payload
                current_offset += CHUNK_SIZE
            if sent != end - start + 1:
                raise IOError(f"Truncated HTTP response: {sent} bytes sent")
        except asyncio.CancelledError:
            log.info("Playback stopped/seeking: %d/%d", channel_id, message_id)
            raise
        except Exception:
            log.exception("Telegram stream failed: %d/%d", channel_id, message_id)
            raise
        finally:
            for task in pending.values():
                task.cancel()
            if pending:
                await asyncio.gather(*pending.values(), return_exceptions=True)
            active_streams -= 1
            seconds = max(0.001, time.perf_counter() - begin)
            log.info(
                "Stream %d/%d sent %.2f MiB in %.2fs (%.2f MiB/s)",
                channel_id,
                message_id,
                sent / 1048576,
                seconds,
                sent / 1048576 / seconds,
            )


@app.get("/")
async def home():
    return {"service": "Fast Telegram MTProto video streaming", "status": "running"}


@app.get("/health")
async def health():
    connected = bool(telegram and telegram.is_connected())
    return JSONResponse(
        status_code=200 if connected else 503,
        content={
            "ok": connected,
            "active_streams": active_streams,
            "parallel_workers": PARALLEL_WORKERS,
            "max_dc_connections": MAX_DC_CONNECTIONS,
            "connections_by_dc": {str(dc): pool.connections for dc, pool in pools.items()},
            "metadata_cache_entries": len(cache),
            "app_bytes_sent_mib": round(sent_bytes / 1048576, 2),
        },
    )


@app.api_route("/stream/{channel_id}/{message_id}", methods=["GET", "HEAD"])
async def stream(
    channel_id: int,
    message_id: int,
    request: Request,
    _: None = Depends(verify_stream_signature),
):
    if telegram is None or not telegram.is_connected():
        raise HTTPException(status_code=503, detail="Telegram unavailable")
    try:
        info = await metadata(channel_id, message_id)
    except HTTPException:
        raise
    except Exception as exc:
        log.exception("Unable to fetch media metadata")
        raise HTTPException(status_code=502, detail="Telegram media lookup failed") from exc

    start, end = parse_range(request.headers.get("range"), info.size)
    length = end - start + 1
    partial = request.headers.get("range") is not None
    headers = {
        "Accept-Ranges": "bytes",
        "Content-Length": str(length),
        "Cache-Control": "private, no-store",
        "X-Content-Type-Options": "nosniff",
        "X-Accel-Buffering": "no",
        "Content-Disposition": "inline",
    }
    if partial:
        headers["Content-Range"] = f"bytes {start}-{end}/{info.size}"
    if request.method == "HEAD":
        return Response(status_code=206 if partial else 200, headers=headers, media_type=info.mime)
    return StreamingResponse(
        stream_video(info, channel_id, message_id, start, end),
        status_code=206 if partial else 200,
        headers=headers,
        media_type=info.mime,
    )


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host=HOST, port=PORT, workers=1)
