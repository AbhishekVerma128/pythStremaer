"""
Bulk-upload videos from a folder to a Telegram channel and save each one
into the MySQL `lectures` table.

Usage:
    python upload.py --folder ./UP_GK --channel -1001234567890 --course-id 1

Files are sorted by name, so name them 01-intro.mp4, 02-history.mp4, ...
Title = file name without extension and number prefix.
"""

import argparse
import asyncio
import os
import re
from pathlib import Path

import pymysql
from dotenv import load_dotenv
from telethon import TelegramClient
from telethon.tl.types import DocumentAttributeVideo

load_dotenv()

VIDEO_EXT = {".mp4", ".mkv", ".mov", ".webm", ".avi"}


def db():
    return pymysql.connect(
        host=os.environ.get("DB_HOST", "127.0.0.1"),
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASS"],
        database=os.environ["DB_NAME"],
        charset="utf8mb4",
        autocommit=True,
    )


def clean_title(stem: str) -> str:
    stem = re.sub(r"^\s*\d+[\s._-]*", "", stem)
    return stem.replace("_", " ").strip() or "Lecture"


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--folder", required=True)
    ap.add_argument("--channel", required=True, type=int)
    ap.add_argument("--course-id", required=True, type=int)
    ap.add_argument("--start-position", type=int, default=None,
                    help="position of first video (default: after last existing)")
    args = ap.parse_args()

    files = sorted(
        p for p in Path(args.folder).iterdir()
        if p.suffix.lower() in VIDEO_EXT
    )
    if not files:
        print("No videos found.")
        return

    conn = db()
    cur = conn.cursor()
    if args.start_position is None:
        cur.execute("SELECT COALESCE(MAX(position),0) FROM lectures WHERE course_id=%s",
                    (args.course_id,))
        pos = cur.fetchone()[0]
    else:
        pos = args.start_position - 1

    client = TelegramClient(os.environ.get("TG_SESSION", "stream_session"),
                            int(os.environ["TG_API_ID"]), os.environ["TG_API_HASH"])
    await client.start()

    for f in files:
        title = clean_title(f.stem)
        print(f"Uploading: {f.name} ...")

        def progress(sent, total, name=f.name):
            print(f"\r  {name}: {sent * 100 // total}%", end="", flush=True)

        msg = await client.send_file(
            args.channel, str(f),
            caption=title,
            supports_streaming=True,
            progress_callback=progress,
        )
        print()

        duration = 0
        if msg.document:
            for a in msg.document.attributes:
                if isinstance(a, DocumentAttributeVideo):
                    duration = int(a.duration)

        pos += 1
        cur.execute(
            "INSERT INTO lectures (course_id, title, channel_id, message_id, duration, position)"
            " VALUES (%s,%s,%s,%s,%s,%s)",
            (args.course_id, title, args.channel, msg.id, duration, pos),
        )
        print(f"  saved: message_id={msg.id} position={pos}")

    await client.disconnect()
    print("Done.")


if __name__ == "__main__":
    asyncio.run(main())
