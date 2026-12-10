"""
Run this ONCE on your own PC. It logs the streaming Telegram account in
and prints a long text (the "session string"). Put that text in Render's
environment variable TG_SESSION_STRING.

Treat the string like a password: anyone who has it can use that Telegram
account. Never share it or put it in git.
"""

import asyncio
import os

from dotenv import load_dotenv
from telethon import TelegramClient
from telethon.sessions import StringSession

load_dotenv()


async def main():
    # The client is created inside a running event loop, so this works on Python 3.14 too.
    client = TelegramClient(StringSession(), int(os.environ["TG_API_ID"]),
                            os.environ["TG_API_HASH"])
    await client.start()  # asks phone number, OTP, 2FA password in the terminal
    me = await client.get_me()
    print(f"\nLogged in as: {me.first_name}\n")
    print("TG_SESSION_STRING =")
    print(client.session.save())
    await client.disconnect()


asyncio.run(main())