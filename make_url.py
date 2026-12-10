"""
Quick tester: build a signed stream URL by hand.

    python make_url.py <channel_id> <message_id> [uid] [ttl_seconds]
"""

import os
import sys
import time

from dotenv import load_dotenv

load_dotenv()

import streamer  # noqa: E402  (reuses make_sig)

channel_id = int(sys.argv[1])
message_id = int(sys.argv[2])
uid = int(sys.argv[3]) if len(sys.argv) > 3 else 1
ttl = int(sys.argv[4]) if len(sys.argv) > 4 else 300
exp = int(time.time()) + ttl
sig = streamer.make_sig(channel_id, message_id, uid, exp)
base = os.environ.get("STREAM_BASE_URL", "http://127.0.0.1:8000")
print(f"{base}/stream/{channel_id}/{message_id}?exp={exp}&uid={uid}&sig={sig}")
