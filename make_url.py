"""
Quick tester: build a signed stream URL by hand.

Usage:
    python make_url.py <channel_id> <message_id> [uid] [ttl_seconds]
"""

import os
import sys
import time
import asyncio

from dotenv import load_dotenv

load_dotenv()


async def main():
    # Import inside a running event loop
    import streamer

    # Read command-line arguments
    channel_id = int(sys.argv[1]) if len(sys.argv) > 1 else -1006073707457
    message_id = int(sys.argv[2]) if len(sys.argv) > 2 else 10
    uid = int(sys.argv[3]) if len(sys.argv) > 3 else 1
    ttl = int(sys.argv[4]) if len(sys.argv) > 4 else 30000

    exp = int(time.time()) + ttl

    sig = streamer.make_sig(
        channel_id,
        message_id,
        uid,
        exp
    )

    base = os.environ.get(
        "STREAM_BASE_URL",
        "http://127.0.0.1:8000"
    ).rstrip("/")

    url = (
        f"{base}/stream/{channel_id}/{message_id}"
        f"?exp={exp}&uid={uid}&sig={sig}"
    )

    print(url)


if __name__ == "__main__":
    asyncio.run(main())