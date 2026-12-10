
"""
Optimized Telegram Video Streaming Server
FastAPI + Telethon

Features:
- Direct video streaming without signature
- HTTP Range support
- Async prefetching
- Metadata caching
- Python 3.14 compatibility
- Download speed monitoring
- Concurrent stream limits
- File reference refresh
- CORS support

URL:
    /stream/{channel_id}/{message_id}
"""

import asyncio
import logging
import os
import re
import time

from collections import OrderedDict
from contextlib import asynccontextmanager, suppress

from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import (
    StreamingResponse,
    JSONResponse,
    Response
)

from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.errors import FileReferenceExpiredError

load_dotenv()


# =========================================================
# CONFIGURATION
# =========================================================

API_ID = int(os.environ["TG_API_ID"])
API_HASH = os.environ["TG_API_HASH"]

SESSION = os.getenv("TG_SESSION", "stream_session")
SESSION_STRING = os.getenv("TG_SESSION_STRING")

# Telegram chunk size: 512 KiB
CHUNK = 512 * 1024

# 16 chunks = 8 MiB per active stream
PREFETCH_CHUNKS = max(
    1, int(os.getenv("PREFETCH_CHUNKS", "16"))
)

MESSAGE_CACHE_TTL = 300
MESSAGE_CACHE_MAX = 512

MAX_CONCURRENT_STREAMS = max(
    1, int(os.getenv("MAX_CONCURRENT_STREAMS", "10"))
)

LOG_INTERVAL = 5

ALLOWED_ORIGINS = [
    origin.strip()
    for origin in os.getenv(
        "ALLOWED_ORIGINS",
        "http://localhost:3000,http://localhost:5173"
    ).split(",")
    if origin.strip()
]


# =========================================================
# LOGGING
# =========================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("telegram-streamer")

logging.getLogger("telethon").setLevel(logging.WARNING)


# =========================================================
# GLOBAL VARIABLES
# =========================================================

client = None
stream_semaphore = None

message_cache = OrderedDict()


# =========================================================
# APPLICATION LIFESPAN
# =========================================================

@asynccontextmanager
async def lifespan(app: FastAPI):

    global client
    global stream_semaphore

    stream_semaphore = asyncio.Semaphore(
        MAX_CONCURRENT_STREAMS
    )

    # Initialize inside a running event loop.
    # Fixes Python 3.14 event loop error.

    client = TelegramClient(
        StringSession(SESSION_STRING)
        if SESSION_STRING else SESSION,
        API_ID,
        API_HASH,
        connection_retries=5,
        request_retries=3,
        retry_delay=1,
        auto_reconnect=True
    )

    logger.info("Connecting to Telegram...")

    try:

        await client.connect()

        if not await client.is_user_authorized():
            raise RuntimeError(
                "Telegram session not authorised. "
                "Run login.py first."
            )

        logger.info("Telegram connected successfully")

        logger.info(
            "Chunk size: %s KB",
            CHUNK // 1024
        )

        logger.info(
            "Prefetch buffer: %.2f MiB per stream",
            CHUNK * PREFETCH_CHUNKS / (1024 * 1024)
        )

        logger.info(
            "Maximum concurrent streams: %s",
            MAX_CONCURRENT_STREAMS
        )

        yield

    finally:

        message_cache.clear()

        if client is not None:
            await client.disconnect()

        logger.info("Telegram disconnected")


# =========================================================
# FASTAPI APPLICATION
# =========================================================

app = FastAPI(
    title="Telegram Video Streamer",
    lifespan=lifespan,
    docs_url=None,
    redoc_url=None
)


# =========================================================
# CORS
# =========================================================

app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=False,
    allow_methods=["GET", "HEAD", "OPTIONS"],
    allow_headers=["Range", "Content-Type"],
    expose_headers=[
        "Content-Length",
        "Content-Range",
        "Accept-Ranges",
        "Content-Type"
    ]
)


# =========================================================
# TELEGRAM MESSAGE CACHE
# =========================================================

async def get_cached_message(
    channel_id: int,
    message_id: int,
    force_refresh: bool = False
):

    key = (channel_id, message_id)
    now = time.monotonic()

    if force_refresh:
        message_cache.pop(key, None)

    cached = message_cache.get(key)

    if cached:

        message, cached_at = cached

        if now - cached_at < MESSAGE_CACHE_TTL:

            message_cache.move_to_end(key)

            logger.debug(
                "Metadata cache HIT: %s",
                key
            )

            return message

        message_cache.pop(key, None)

    logger.debug(
        "Metadata cache MISS: %s",
        key
    )

    message = await client.get_messages(
        channel_id,
        ids=message_id
    )

    if message and message.media:

        message_cache[key] = (
            message,
            time.monotonic()
        )

        message_cache.move_to_end(key)

        while len(message_cache) > MESSAGE_CACHE_MAX:
            message_cache.popitem(last=False)

    return message


# =========================================================
# HTTP RANGE PARSER
# =========================================================

def parse_range(
    header: str | None,
    size: int
) -> tuple[int, int]:

    def invalid_range():

        raise HTTPException(
            status_code=416,
            detail="Range not satisfiable",
            headers={
                "Content-Range": f"bytes */{size}",
                "Accept-Ranges": "bytes"
            }
        )

    if size <= 0:
        invalid_range()

    if not header:
        return 0, size - 1

    match = re.fullmatch(
        r"bytes=(\d*)-(\d*)",
        header.strip()
    )

    if not match:
        invalid_range()

    start_value, end_value = match.groups()

    if not start_value and not end_value:
        invalid_range()

    # Suffix range: bytes=-1024

    if not start_value:

        suffix_length = int(end_value)

        if suffix_length <= 0:
            invalid_range()

        start = max(size - suffix_length, 0)
        end = size - 1

        return start, end

    # Normal range: bytes=1024-2048
    # Open range: bytes=1024-

    start = int(start_value)

    end = (
        int(end_value)
        if end_value else size - 1
    )

    end = min(end, size - 1)

    if start >= size or start > end:
        invalid_range()

    return start, end


# =========================================================
# OPTIMIZED TELEGRAM STREAM GENERATOR
# =========================================================

async def telegram_stream(
    message,
    channel_id: int,
    message_id: int,
    start: int,
    end: int,
    size: int
):

    length = end - start + 1

    queue = asyncio.Queue(
        maxsize=PREFETCH_CHUNKS
    )

    sentinel = object()

    async def producer():

        current_message = message

        downloaded = 0
        retries = 0

        started_at = time.perf_counter()
        last_log = started_at

        try:

            while downloaded < length:

                current_offset = start + downloaded

                # Align offset to 512 KiB boundary.

                aligned_offset = (
                    current_offset
                    - (current_offset % CHUNK)
                )

                skip = current_offset - aligned_offset

                downloader = client.iter_download(
                    current_message.media,
                    offset=aligned_offset,
                    request_size=CHUNK,
                    chunk_size=CHUNK,
                    file_size=size
                )

                first_chunk = True

                try:

                    async for chunk in downloader:

                        if first_chunk:

                            chunk = chunk[skip:]
                            first_chunk = False

                        remaining = length - downloaded

                        if remaining <= 0:
                            break

                        if len(chunk) > remaining:
                            chunk = chunk[:remaining]

                        if not chunk:
                            continue

                        await queue.put(bytes(chunk))

                        downloaded += len(chunk)

                        now = time.perf_counter()

                        if now - last_log >= LOG_INTERVAL:

                            elapsed = max(
                                now - started_at,
                                0.001
                            )

                            speed = (
                                downloaded
                                / elapsed
                                / (1024 * 1024)
                            )

                            progress = (
                                downloaded / length
                            ) * 100

                            logger.info(
                                "Video %s/%s | "
                                "Downloaded: %.2f MiB | "
                                "Speed: %.2f MiB/s | "
                                "Progress: %.1f%% | "
                                "Buffer: %s/%s",
                                channel_id,
                                message_id,
                                downloaded / (1024 * 1024),
                                speed,
                                progress,
                                queue.qsize(),
                                PREFETCH_CHUNKS
                            )

                            last_log = now

                        if downloaded >= length:
                            break

                    if downloaded < length:

                        raise IOError(
                            "Telegram returned incomplete data"
                        )

                except FileReferenceExpiredError:

                    retries += 1

                    if retries > 2:
                        raise

                    logger.warning(
                        "File reference expired. Refreshing..."
                    )

                    current_message = await get_cached_message(
                        channel_id,
                        message_id,
                        force_refresh=True
                    )

                    if (
                        not current_message
                        or not current_message.media
                    ):

                        raise IOError(
                            "Telegram media no longer available"
                        )

                    refreshed_doc = current_message.document
                    original_doc = message.document

                    if (
                        not refreshed_doc
                        or refreshed_doc.id != original_doc.id
                        or refreshed_doc.size != size
                    ):

                        raise IOError(
                            "Telegram media changed"
                        )

                finally:

                    await downloader.close()

            await queue.put(sentinel)

        except asyncio.CancelledError:

            logger.debug(
                "Download cancelled: %s/%s",
                channel_id,
                message_id
            )

            raise

        except Exception as exc:

            logger.exception(
                "Telegram download failed: %s/%s",
                channel_id,
                message_id
            )

            await queue.put(exc)

    # Limit concurrent streams.

    async with stream_semaphore:

        producer_task = asyncio.create_task(
            producer()
        )

        sent = 0
        started_at = time.perf_counter()

        try:

            while True:

                chunk = await queue.get()

                if chunk is sentinel:
                    break

                if isinstance(chunk, Exception):
                    raise chunk

                sent += len(chunk)

                yield chunk

        except asyncio.CancelledError:

            logger.info(
                "Browser disconnected: %s/%s",
                channel_id,
                message_id
            )

            raise

        finally:

            producer_task.cancel()

            with suppress(asyncio.CancelledError):
                await producer_task

            elapsed = max(
                time.perf_counter() - started_at,
                0.001
            )

            logger.info(
                "Stream closed | %s/%s | "
                "Sent: %.2f MiB | "
                "Average speed: %.2f MiB/s",
                channel_id,
                message_id,
                sent / (1024 * 1024),
                sent / elapsed / (1024 * 1024)
            )


# =========================================================
# HEALTH CHECK
# =========================================================

@app.get("/health")
async def health():

    connected = (
        client is not None
        and client.is_connected()
    )

    return JSONResponse(
        status_code=200 if connected else 503,
        content={
            "ok": connected,
            "telegram_connected": connected,
            "cached_messages": len(message_cache),
            "chunk_size_kb": CHUNK // 1024,
            "prefetch_chunks": PREFETCH_CHUNKS,
            "buffer_mb": (
                CHUNK * PREFETCH_CHUNKS
            ) / (1024 * 1024),
            "max_concurrent_streams": MAX_CONCURRENT_STREAMS
        }
    )


# =========================================================
# DIRECT VIDEO STREAM ENDPOINT
# =========================================================

@app.api_route(
    "/stream/{channel_id}/{message_id}",
    methods=["GET", "HEAD"]
)
async def stream(
    channel_id: int,
    message_id: int,
    request: Request
):

    # No signature verification.
    # No expiry.
    # No user ID required.

    if client is None or not client.is_connected():

        raise HTTPException(
            status_code=503,
            detail="Telegram connection unavailable"
        )

    metadata_started = time.perf_counter()

    message = await get_cached_message(
        channel_id,
        message_id
    )

    metadata_time = (
        time.perf_counter() - metadata_started
    ) * 1000

    if not message or not message.media:

        raise HTTPException(
            status_code=404,
            detail="Video not found"
        )

    doc = (
        getattr(message, "document", None)
        or getattr(message, "video", None)
    )

    if doc is None:

        raise HTTPException(
            status_code=404,
            detail="Not a video"
        )

    size = doc.size

    mime = (
        getattr(doc, "mime_type", None)
        or "video/mp4"
    )

    if not mime.startswith("video/"):

        raise HTTPException(
            status_code=415,
            detail="Unsupported media type"
        )

    range_header = request.headers.get("range")

    start, end = parse_range(
        range_header,
        size
    )

    length = end - start + 1

    status = 206 if range_header else 200

    headers = {
        "Content-Type": mime,
        "Accept-Ranges": "bytes",
        "Content-Length": str(length),
        "Cache-Control": "private, no-store",
        "X-Content-Type-Options": "nosniff",
        "X-Accel-Buffering": "no",
        "Content-Disposition": "inline"
    }

    if status == 206:

        headers["Content-Range"] = (
            f"bytes {start}-{end}/{size}"
        )

    logger.info(
        "Stream request | "
        "Video: %s/%s | "
        "Range: %s-%s | "
        "Size: %.2f MiB | "
        "Metadata: %.2f ms",
        channel_id,
        message_id,
        start,
        end,
        length / (1024 * 1024),
        metadata_time
    )

    # HEAD request returns metadata only.

    if request.method == "HEAD":

        return Response(
            status_code=status,
            headers=headers
        )

    return StreamingResponse(
        telegram_stream(
            message=message,
            channel_id=channel_id,
            message_id=message_id,
            start=start,
            end=end,
            size=size
        ),
        status_code=status,
        headers=headers
    )


# =========================================================
# ERROR HANDLER
# =========================================================

@app.exception_handler(HTTPException)
async def http_exc(
    request: Request,
    exc: HTTPException
):

    return JSONResponse(
        content={
            "error": exc.detail
        },
        status_code=exc.status_code,
        headers=exc.headers
    )


# =========================================================
# RUN SERVER
# =========================================================

if __name__ == "__main__":

    import uvicorn

    uvicorn.run(
        app,
        host="127.0.0.1",
        port=int(os.getenv("PORT", "8000")),
        access_log=True
    )
