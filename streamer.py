"""
Telegram video streamer (FastAPI + Telethon).

- Videos live in private Telegram channels.
- PHP backend decides who may watch and builds a signed, short-lived URL.
- This server only verifies the signature, then streams the video to the
  browser with HTTP Range support (seeking works).

URL format:
    /stream/{channel_id}/{message_id}?exp=<unix>&uid=<user_id>&sig=<hex>

sig = HMAC-SHA256(STREAM_SECRET, f"{channel_id}:{message_id}:{uid}:{exp}")
"""

import hmac
import hashlib
import os
import re
import time
from contextlib import asynccontextmanager

from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse, JSONResponse
from telethon import TelegramClient
from telethon.sessions import StringSession

load_dotenv()

API_ID = int(os.environ["TG_API_ID"])
API_HASH = os.environ["TG_API_HASH"]
SESSION = os.environ.get("TG_SESSION", "stream_session")
STREAM_SECRET = os.environ["STREAM_SECRET"].encode()
CHUNK = 512 * 1024  # 512 KB per chunk, Telegram's preferred size multiple

# On Render (and other hosts with an ephemeral disk) use TG_SESSION_STRING.
# Locally you can keep using the .session file.
SESSION_STRING = os.environ.get("TG_SESSION_STRING")
client = TelegramClient(
    StringSession(SESSION_STRING) if SESSION_STRING else SESSION,
    API_ID, API_HASH,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await client.connect()
    if not await client.is_user_authorized():
        raise RuntimeError("Telegram session not authorised. Run login.py first.")
    yield
    await client.disconnect()


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None)


def make_sig(channel_id: int, message_id: int, uid: int, exp: int) -> str:
    msg = f"{channel_id}:{message_id}:{uid}:{exp}".encode()
    return hmac.new(STREAM_SECRET, msg, hashlib.sha256).hexdigest()


def verify(channel_id: int, message_id: int, uid: int, exp: int, sig: str) -> None:
    if exp < int(time.time()):
        raise HTTPException(status_code=403, detail="Link expired")
    good = make_sig(channel_id, message_id, uid, exp)
    if not hmac.compare_digest(good, sig):
        raise HTTPException(status_code=403, detail="Bad signature")


def parse_range(header: str | None, size: int) -> tuple[int, int]:
    """Return (start, end) inclusive."""
    if not header:
        return 0, size - 1
    m = re.match(r"bytes=(\d*)-(\d*)", header)
    if not m:
        return 0, size - 1
    s, e = m.groups()
    if s == "" and e == "":
        return 0, size - 1
    if s == "":  # suffix range: last N bytes
        n = int(e)
        return max(size - n, 0), size - 1
    start = int(s)
    end = int(e) if e else size - 1
    end = min(end, size - 1)
    if start > end or start >= size:
        raise HTTPException(status_code=416, detail="Range not satisfiable")
    return start, end


@app.get("/health")
async def health():
    return {"ok": True}


@app.get("/stream/{channel_id}/{message_id}")
async def stream(channel_id: int, message_id: int, request: Request,
                 exp: int, uid: int, sig: str):
    verify(channel_id, message_id, uid, exp, sig)

    msg = await client.get_messages(channel_id, ids=message_id)
    if not msg or not msg.media:
        raise HTTPException(status_code=404, detail="Video not found")

    doc = getattr(msg, "document", None) or getattr(msg, "video", None)
    if doc is None:
        raise HTTPException(status_code=404, detail="Not a video")

    size = doc.size
    mime = getattr(doc, "mime_type", None) or "video/mp4"
    start, end = parse_range(request.headers.get("range"), size)
    length = end - start + 1

    # Telegram wants offsets aligned to 4 KB and limits as multiples of 4 KB.
    aligned = start - (start % 4096)
    skip = start - aligned

    async def body():
        sent = 0
        first = True
        async for chunk in client.iter_download(
            msg.media, offset=aligned, request_size=CHUNK
        ):
            if first:
                chunk = chunk[skip:]
                first = False
            if sent + len(chunk) > length:
                chunk = chunk[: length - sent]
            sent += len(chunk)
            if chunk:
                yield chunk
            if sent >= length:
                break

    headers = {
        "Content-Type": mime,
        "Accept-Ranges": "bytes",
        "Content-Length": str(length),
        "Cache-Control": "private, no-store",
        "X-Content-Type-Options": "nosniff",
    }
    status = 206 if request.headers.get("range") else 200
    if status == 206:
        headers["Content-Range"] = f"bytes {start}-{end}/{size}"
    return StreamingResponse(body(), status_code=status, headers=headers)


@app.exception_handler(HTTPException)
async def http_exc(_, exc: HTTPException):
    return JSONResponse({"error": exc.detail}, status_code=exc.status_code)
