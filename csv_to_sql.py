
import argparse
import csv
import os
import sys
from pathlib import Path

import pymysql
from dotenv import load_dotenv


# Load .env from the script directory
BASE_DIR = Path(__file__).resolve().parent
ENV_FILE = BASE_DIR / ".env"

load_dotenv(dotenv_path=ENV_FILE, override=True)


def db():
    required = ["DB_HOST", "DB_USER", "DB_PASS", "DB_NAME"]

    missing = [
        key for key in required
        if not os.environ.get(key)
    ]

    if missing:
        sys.exit(
            f"Missing environment variables: {', '.join(missing)}\n"
            f"Check .env file: {ENV_FILE}"
        )

    host = os.environ["DB_HOST"]
    port = int(os.environ.get("DB_PORT", "3306"))

    print(f"Connecting to MySQL: {host}:{port}")
    print(f"Database: {os.environ['DB_NAME']}")

    try:
        conn = pymysql.connect(
            host=host,
            port=port,
            user=os.environ["DB_USER"],
            password=os.environ["DB_PASS"],
            database=os.environ["DB_NAME"],
            charset="utf8mb4",
            autocommit=False,
            connect_timeout=15,
            read_timeout=30,
            write_timeout=30,
        )

        print("MySQL connected successfully!")
        return conn

    except pymysql.err.OperationalError as e:
        sys.exit(
            f"\nMySQL connection failed: {e}\n"
            "Check database credentials, hostname, port "
            "and Hostinger Remote MySQL permissions."
        )


def insert_rows(rows, course_id: int, free_first: int = 0):

    conn = db()
    added = 0
    skipped = 0
    updated = 0

    try:
        with conn.cursor() as cur:

            cur.execute(
                "SELECT 1 FROM courses WHERE id=%s",
                (course_id,)
            )

            if not cur.fetchone():
                raise ValueError(
                    f"Course id {course_id} not found. "
                    "Create it in courses first."
                )

            cur.execute(
                """
                SELECT COALESCE(MAX(position), 0)
                FROM lectures
                WHERE course_id=%s
                """,
                (course_id,)
            )

            pos = cur.fetchone()[0]

            cur.execute("SELECT @@SESSION.sql_mode")
            modes = set((cur.fetchone()[0] or "").split(",")) - {""}
            modes.add("STRICT_ALL_TABLES")
            cur.execute("SET SESSION sql_mode=%s", (",".join(sorted(modes)),))

            for i, r in enumerate(rows):

                kind = (r.get("type") or "").strip().lower()
                if kind not in {"video", "pdf"}:
                    raise ValueError(f"Invalid type at CSV row {i + 2}: {kind!r}")

                channel_id = int(r["channel_id"])
                message_id = int(r["message_id"])

                cur.execute(
                    """
                    SELECT kind FROM lectures
                    WHERE channel_id=%s AND message_id=%s AND course_id=%s
                    """,
                    (channel_id, message_id, course_id)
                )

                existing = cur.fetchone()
                if existing:
                    if existing[0] != kind:
                        cur.execute(
                            "UPDATE lectures SET kind=%s WHERE channel_id=%s AND message_id=%s AND course_id=%s",
                            (kind, channel_id, message_id, course_id)
                        )
                        updated += 1
                    else:
                        skipped += 1
                    continue

                pos += 1

                title = (
                    r.get("title") or ""
                ).strip() or f"Lecture {message_id}"

                topic = (
                    r.get("topic") or ""
                ).strip()[:100]

                duration = int(
                    float(r.get("duration") or 0)
                )

                is_free = 1 if i < free_first else 0

                cur.execute(
                    """
                    INSERT INTO lectures (
                        course_id,
                        kind,
                        title,
                        topic,
                        channel_id,
                        message_id,
                        duration,
                        position,
                        is_free
                    )
                    VALUES (
                        %s, %s, %s, %s, %s,
                        %s, %s, %s, %s
                    )
                    """,
                    (
                        course_id,
                        kind,
                        title,
                        topic,
                        channel_id,
                        message_id,
                        duration,
                        pos,
                        is_free
                    )
                )

                added += 1

                print(f"[{added}] Added: [{kind}] {title}")

        conn.commit()

        print("\nImport completed successfully!")
        print(f"Added   : {added}")
        print(f"Updated : {updated}")
        print(f"Skipped : {skipped}")
        print(f"Total   : {len(rows)}")

    except Exception as e:
        conn.rollback()
        sys.exit(f"Import failed. Changes rolled back: {e}")

    finally:
        conn.close()
        print("Database connection closed.")


def main():

    ap = argparse.ArgumentParser()

    ap.add_argument("--csv", required=True)
    ap.add_argument("--course-id", required=True, type=int)
    ap.add_argument("--free-first", type=int, default=0)

    args = ap.parse_args()

    csv_path = Path(args.csv)

    if not csv_path.is_file():
        sys.exit(f"CSV file not found: {csv_path}")

    with open(
        csv_path,
        newline="",
        encoding="utf-8-sig"
    ) as f:

        rows = list(csv.DictReader(f))

    print(f"CSV file: {csv_path}")
    print(f"Total lectures: {len(rows)}")

    insert_rows(
        rows,
        args.course_id,
        args.free_first
    )


if __name__ == "__main__":
    main()
