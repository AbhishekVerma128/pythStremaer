"""
Run this ONCE to log the dedicated streaming Telegram account in.
It creates stream_session.session and lists your channels with their IDs.

Use a separate Telegram account (not your personal number) and make it a
member of every private course channel.
"""

import asyncio
import os

# Python 3.14+ no longer creates an event loop automatically; Telethon's sync mode needs one.
asyncio.set_event_loop(asyncio.new_event_loop())

from dotenv import load_dotenv
from telethon.sync import TelegramClient

load_dotenv()

client = TelegramClient(
    os.environ.get("TG_SESSION", "stream_session"),
    int(os.environ["TG_API_ID"]),
    os.environ["TG_API_HASH"],
)

client.start()  # asks phone number, OTP, 2FA password in the terminal
me = client.get_me()
print(f"Logged in as: {me.first_name} ({me.phone})")

print("\nChannels this account can see (copy the ID for index_channel.py):")
for d in client.iter_dialogs():
    if d.is_channel:
        print(f"  {d.id}\t{d.name}")

client.disconnect()