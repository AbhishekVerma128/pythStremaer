"""
Insert videos from a CSV (made by index_channel.py) into the `lectures` table.

    python import_csv.py --csv up_gk.csv --course-id 1 [--free-first 1]

--free-first N  marks the first N lectures as free demo lectures.
Rows already present (same channel_id + message_id) are skipped.
"""

import argparse
import csv
import os

import pymysql
from dotenv import load_dotenv

load_dotenv()


def db():
    return pymysql.connect(
        host=os.environ.get("DB_HOST", "127.0.0.1"),
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASS"],
        database=os.environ["DB_NAME"],
        charset="utf8mb4",
        autocommit=False,
    )


def insert_rows(rows, course_id: int, free_first: int = 0):
    conn = db()
    cur = conn.cursor()

    cur.execute("SELECT 1 FROM courses WHERE id=%s", (course_id,))
    if not cur.fetchone():
        raise SystemExit(f"Course id {course_id} not found. Create it in `courses` first.")

    cur.execute("SELECT COALESCE(MAX(position),0) FROM lectures WHERE course_id=%s", (course_id,))
    pos = cur.fetchone()[0]

    added = skipped = 0
    for i, r in enumerate(rows):
        channel_id = int(r["channel_id"])
        message_id = int(r["message_id"])
        cur.execute("SELECT 1 FROM lectures WHERE channel_id=%s AND message_id=%s",
                    (channel_id, message_id))
        if cur.fetchone():
            skipped += 1
            continue
        pos += 1
        cur.execute(
            "INSERT INTO lectures (course_id, title, channel_id, message_id, duration, position, is_free)"
            " VALUES (%s,%s,%s,%s,%s,%s,%s)",
            (course_id, str(r["title"]).strip() or f"Lecture {message_id}",
             channel_id, message_id, int(r.get("duration") or 0), pos,
             1 if i < free_first else 0),
        )
        added += 1

    conn.commit()
    conn.close()
    print(f"Added {added}, skipped {skipped} (already in DB).")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", required=True)
    ap.add_argument("--course-id", required=True, type=int)
    ap.add_argument("--free-first", type=int, default=0)
    args = ap.parse_args()

    with open(args.csv, newline="", encoding="utf-8-sig") as f:
        rows = list(csv.DictReader(f))
    insert_rows(rows, args.course_id, args.free_first)


if __name__ == "__main__":
    main()
