"""
Scan an EXISTING Telegram channel and list every video / PDF in it.

Step 1 (review first, recommended):
    python index_channel.py --channel -1001234567890 --csv up_gk.csv
  -> writes up_gk.csv. Open it in Excel/Sheets, fix titles, delete rows you
     don't want, reorder if needed.

Step 2:
    python import_csv.py --csv up_gk.csv --course-id 1

Or do both in one go (no review):
    python index_channel.py --channel -1001234567890 --course-id 1

The account used (TG_SESSION) must be a member of the channel.
"""

import argparse
import asyncio
import csv
import os
import re

from dotenv import load_dotenv
from telethon import TelegramClient
from telethon.tl.types import DocumentAttributeVideo

load_dotenv()

FIELD_RE = re.compile(r"^\s*(index|title|topic|batch)\s*[:：]\s*(.+?)\s*$", re.I)
EXT_RE = re.compile(r"\.(mp4|mkv|mov|webm|avi|pdf)\s*$", re.I)


def parse_caption(msg) -> dict:
    """Read 'Index: 2111 / Title: ... / Topic: ... / Batch: ...' style captions."""
    fields = {}
    for line in (msg.message or "").splitlines():
        m = FIELD_RE.match(line)
        if m:
            fields.setdefault(m.group(1).lower(), re.sub(r"\s+", " ", m.group(2)))
    return fields


def title_from(msg, fields=None) -> str:
    """'Title:' field in caption, else caption first line, else file name, else 'Lecture <id>'."""
    t = EXT_RE.sub("", (fields or {}).get("title", "")).strip()
    if t:
        return t[:200]
    text = (msg.message or "").strip()
    if text:
        first = text.splitlines()[0].strip()
        return re.sub(r"\s+", " ", first)[:200]
    if msg.file and msg.file.name:
        name = os.path.splitext(msg.file.name)[0]
        return re.sub(r"[_]+", " ", name)[:200]
    return f"Lecture {msg.id}"


def kind_of(msg):
    """Return 'video', 'pdf', or None (everything else is ignored)."""
    if not msg.document:
        return None
    mime = (msg.document.mime_type or "")
    if mime.startswith("video/") or any(
            isinstance(a, DocumentAttributeVideo) for a in msg.document.attributes):
        return "video"
    name = (msg.file.name or "").lower() if msg.file else ""
    if mime == "application/pdf" or name.endswith(".pdf"):
        return "pdf"
    return None


def duration_of(msg) -> int:
    for a in msg.document.attributes:
        if isinstance(a, DocumentAttributeVideo):
            return int(a.duration)
    return 0


async def scan(channel: int):
    client = TelegramClient(os.environ.get("TG_SESSION", "stream_session"),
                            int(os.environ["TG_API_ID"]), os.environ["TG_API_HASH"])
    await client.start()
    rows = []
    # reverse=True -> oldest first, so lectures come out in upload order
    async for msg in client.iter_messages(channel, reverse=True):
        kind = kind_of(msg)
        if kind:
            fields = parse_caption(msg)
            rows.append({
                "channel_id": channel,
                "type": kind,
                "message_id": msg.id,
                "index": fields.get("index", ""),
                "topic": fields.get("topic", ""),
                "batch": fields.get("batch", ""),
                "title": title_from(msg, fields),
                "duration": duration_of(msg),
                "size_mb": round(msg.document.size / 1048576, 1),
                "date": msg.date.strftime("%Y-%m-%d"),
            })
    await client.disconnect()
    # If every row has a numeric "Index:" in its caption, use it as the lecture order.
    if rows and all(str(r["index"]).isdigit() for r in rows):
        rows.sort(key=lambda r: (int(r["index"]), r["message_id"]))
    return rows


def write_csv(rows, path):
    with open(path, "w", newline="", encoding="utf-8-sig") as f:  # utf-8-sig: Excel opens Hindi fine
        w = csv.DictWriter(f, fieldnames=["channel_id", "message_id", "type", "index", "title",
                                          "topic", "batch", "duration", "size_mb", "date"])
        w.writeheader()
        w.writerows(rows)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--channel", required=True, type=int)
    ap.add_argument("--csv", help="write results to this CSV (no DB insert)")
    ap.add_argument("--course-id", type=int, help="insert straight into DB for this course")
    args = ap.parse_args()

    if not args.csv and not args.course_id:
        ap.error("give --csv (review first) or --course-id (insert directly)")

    rows = asyncio.run(scan(args.channel))
    n_vid = sum(1 for r in rows if r["type"] == "video")
    n_pdf = sum(1 for r in rows if r["type"] == "pdf")
    print(f"Found {n_vid} videos and {n_pdf} PDFs.")
    if not rows:
        return

    if args.csv:
        write_csv(rows, args.csv)
        print(f"Saved {args.csv}. Edit it, then run:\n"
              f"  python import_csv.py --csv {args.csv} --course-id <ID>")
    else:
        from import_csv import insert_rows
        insert_rows(rows, args.course_id)


if __name__ == "__main__":
    main()