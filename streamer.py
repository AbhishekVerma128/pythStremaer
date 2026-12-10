
"""
Telegram Video Streaming Server
FastAPI + Telethon

Features:
- Direct video URL without signature
- Parallel chunk downloading
- Ordered streaming
- HTTP Range support
- Video seeking
- Metadata caching
- Python 3.14 compatibility
- Automatic file reference refresh
- Concurrent stream limits
- Speed monitoring
- Render deployment support

URL:
    /stream/{channel_id}/{message_id}
"""

import asyncio
import logging
import os
import re
import time

from collections import OrderedDict
from contextlib import asynccontextmanager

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

HOST = os.getenv("HOST", "127.0.0.1")
PORT = int(os.getenv("PORT", "8000"))

# Telegram request size: 512 KiB
CHUNK = 512 * 1024

# Parallel download requests per stream
PARALLEL_WORKERS = max(
    1,
    min(16, int(os.getenv("PARALLEL_WORKERS", "4")))
)

# Maximum simultaneous video streams
MAX_CONCURRENT_STREAMS = max(
    1,
    int(os.getenv("MAX_CONCURRENT_STREAMS", "5"))
)

# Global Telegram download concurrency
MAX_DOWNLOAD_REQUESTS = max(
    1,
    int(os.getenv("MAX_DOWNLOAD_REQUESTS", "16"))
)

# Metadata cache
MESSAGE_CACHE_TTL = 300
MESSAGE_CACHE_MAX = 512

# Speed logging interval
LOG_INTERVAL = 5

# Individual chunk timeout
DOWNLOAD_TIMEOUT = 45

ALLOWED_ORIGINS = [
    origin.strip()
    for origin in os.getenv(
        "ALLOWED_ORIGINS",
        "http://localhost:3000,http://localhost:5173"
    ).split(",")
    if origin.strip()
]

# Optional channel allowlist.
# Empty means all channels accessible to the session.
ALLOWED_CHANNELS = {
    int(value.strip())
    for value in os.getenv(
        "ALLOWED_CHANNELS", ""
    ).split(",")
    if value.strip()
}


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
download_semaphore = None

message_cache = OrderedDict()

active_streams = 0
total_bytes_sent = 0


# =========================================================
# APPLICATION LIFESPAN
# =========================================================

@asynccontextmanager
async def lifespan(app: FastAPI):

    global client
    global stream_semaphore
    global download_semaphore

    stream_semaphore = asyncio.Semaphore(
        MAX_CONCURRENT_STREAMS
    )

    download_semaphore = asyncio.Semaphore(
        MAX_DOWNLOAD_REQUESTS
    )

    # Initialize Telegram inside running event loop.
    # Compatible with Python 3.14.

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
                "Telegram session not authorized. "
                "Run login.py first."
            )

        logger.info("Telegram connected successfully")

        logger.info(
            "Parallel workers: %s",
            PARALLEL_WORKERS
        )

        logger.info(
            "Maximum concurrent streams: %s",
            MAX_CONCURRENT_STREAMS
        )

        logger.info(
            "Global download concurrency: %s",
            MAX_DOWNLOAD_REQUESTS
        )

        logger.info(
            "Chunk size: %s KiB",
            CHUNK // 1024
        )

        logger.info(
            "Parallel chunk window: %.2f MiB per stream",
            PARALLEL_WORKERS * CHUNK / (1024 * 1024)
        )

        if not ALLOWED_CHANNELS:
            logger.warning(
                "No channel allowlist configured."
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
    title="Telegram Parallel Video Streamer",
    version="3.0.0",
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

            return message

        message_cache.pop(key, None)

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

        return (
            max(size - suffix_length, 0),
            size - 1
        )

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
# PARALLEL TELEGRAM STREAMING
# =========================================================

async def telegram_stream(
    message,
    channel_id: int,
    message_id: int,
    start: int,
    end: int,
    size: int
):

    global active_streams
    global total_bytes_sent

    length = end - start + 1

    aligned_start = start - (start % CHUNK)

    current_message = message

    refresh_lock = asyncio.Lock()

    pending = {}

    sent = 0

    original_doc = message.document


    # =====================================================
    # DOWNLOAD SINGLE CHUNK
    # =====================================================

    async def download_chunk(offset: int):

        nonlocal current_message

        expected = min(
            CHUNK,
            size - offset
        )

        for attempt in range(3):

            active_message = current_message

            try:

                async with download_semaphore:

                    downloader = client.iter_download(
                        active_message.media,
                        offset=offset,
                        request_size=CHUNK,
                        chunk_size=CHUNK,
                        limit=1,
                        file_size=size
                    )

                    try:

                        async with asyncio.timeout(
                            DOWNLOAD_TIMEOUT
                        ):

                            async for chunk in downloader:

                                data = bytes(chunk)

                                if len(data) != expected:

                                    raise IOError(
                                        f"Incomplete chunk "
                                        f"at offset {offset}: "
                                        f"{len(data)}/{expected}"
                                    )

                                return data

                        raise IOError(
                            f"No data at offset {offset}"
                        )

                    finally:

                        await downloader.close()

            except FileReferenceExpiredError:

                if attempt == 2:
                    raise

                async with refresh_lock:

                    if current_message is active_message:

                        logger.warning(
                            "Refreshing expired file reference"
                        )

                        refreshed = await get_cached_message(
                            channel_id,
                            message_id,
                            force_refresh=True
                        )

                        if (
                            not refreshed
                            or not refreshed.document
                            or refreshed.document.id
                            != original_doc.id
                            or refreshed.document.size != size
                        ):

                            raise IOError(
                                "Telegram media changed "
                                "or is unavailable"
                            )

                        current_message = refreshed

            except (TimeoutError, OSError) as exc:

                if attempt == 2:
                    raise

                logger.warning(
                    "Chunk retry | Offset: %s | "
                    "Attempt: %s | Error: %s",
                    offset,
                    attempt + 1,
                    exc
                )

                await asyncio.sleep(
                    0.5 * (attempt + 1)
                )

        raise IOError(
            f"Unable to download chunk at {offset}"
        )


    # =====================================================
    # ORDERED PARALLEL DOWNLOAD
    # =====================================================

    async with stream_semaphore:

        active_streams += 1

        started_at = time.perf_counter()
        last_log = started_at

        next_offset = aligned_start
        current_offset = aligned_start

        try:

            # Start initial parallel downloads.

            for _ in range(PARALLEL_WORKERS):

                if next_offset > end:
                    break

                pending[next_offset] = asyncio.create_task(
                    download_chunk(next_offset)
                )

                next_offset += CHUNK


            # Send downloaded chunks in correct order.

            while current_offset <= end:

                task = pending[current_offset]

                chunk = await task

                pending.pop(current_offset)

                # Trim unnecessary bytes from first
                # and last chunks.

                chunk_start = max(
                    0,
                    start - current_offset
                )

                chunk_end = min(
                    len(chunk),
                    end - current_offset + 1
                )

                data = chunk[
                    chunk_start:chunk_end
                ]

                # Schedule next download.

                if next_offset <= end:

                    pending[next_offset] = asyncio.create_task(
                        download_chunk(next_offset)
                    )

                    next_offset += CHUNK

                if data:

                    yield data

                    sent += len(data)

                    total_bytes_sent += len(data)

                now = time.perf_counter()

                if now - last_log >= LOG_INTERVAL:

                    elapsed = max(
                        now - started_at,
                        0.001
                    )

                    speed = (
                        sent
                        / elapsed
                        / (1024 * 1024)
                    )

                    ready = sum(
                        task.done()
                        for task in pending.values()
                    )

                    logger.info(
                        "Parallel Stream | "
                        "Video: %s/%s | "
                        "Sent: %.2f MiB | "
                        "Speed: %.2f MiB/s | "
                        "Mbps: %.2f | "
                        "Ready: %s/%s | "
                        "Active: %s",
                        channel_id,
                        message_id,
                        sent / (1024 * 1024),
                        speed,
                        speed * 8.388608,
                        ready,
                        len(pending),
                        active_streams
                    )

                    last_log = now

                current_offset += CHUNK

            if sent != length:

                raise IOError(
                    f"Incomplete stream: "
                    f"{sent}/{length} bytes"
                )

        except asyncio.CancelledError:

            logger.info(
                "Stream cancelled: %s/%s",
                channel_id,
                message_id
            )

            raise

        except Exception:

            logger.exception(
                "Streaming failed: %s/%s",
                channel_id,
                message_id
            )

            raise

        finally:

            # Cancel pending downloads when browser
            # closes the video or seeks.

            for task in pending.values():

                task.cancel()

            try:

                if pending:

                    await asyncio.gather(
                        *pending.values(),
                        return_exceptions=True
                    )

            finally:

                pending.clear()

                active_streams -= 1

                elapsed = max(
                    time.perf_counter() - started_at,
                    0.001
                )

                logger.info(
                    "Stream closed | "
                    "Video: %s/%s | "
                    "Sent: %.2f MiB | "
                    "Average: %.2f MiB/s | "
                    "Active: %s",
                    channel_id,
                    message_id,
                    sent / (1024 * 1024),
                    sent / elapsed / (1024 * 1024),
                    active_streams
                )


# =========================================================
# ROOT ENDPOINT
# =========================================================

@app.get("/")
async def home():

    return {
        "status": "running",
        "service": "Telegram Parallel Video Streamer",
        "version": "3.0.0",
        "parallel_workers": PARALLEL_WORKERS
    }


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
            "parallel_workers": PARALLEL_WORKERS,
            "chunk_size_kb": CHUNK // 1024,
            "max_concurrent_streams": MAX_CONCURRENT_STREAMS,
            "max_download_requests": MAX_DOWNLOAD_REQUESTS,
            "active_streams": active_streams,
            "cached_messages": len(message_cache),
            "parallel_window_mib": round(
                PARALLEL_WORKERS * CHUNK
                / (1024 * 1024),
                2
            ),
            "total_sent_mib": round(
                total_bytes_sent / (1024 * 1024),
                2
            )
        }
    )


# =========================================================
# VIDEO STREAM ENDPOINT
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
    # No user ID.
    # No URL expiry.

    if (
        ALLOWED_CHANNELS
        and channel_id not in ALLOWED_CHANNELS
    ):

        raise HTTPException(
            status_code=403,
            detail="Channel not allowed"
        )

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

    doc = getattr(
        message,
        "document",
        None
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

    # HEAD requests do not download video data.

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
# START SERVER
# =========================================================

if __name__ == "__main__":

    import uvicorn

    uvicorn.run(
        app,
        host=HOST,
        port=PORT,
        workers=1,
        access_log=True
    )
