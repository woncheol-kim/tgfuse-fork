#!/home/woncheol/.local/bin/tgfuse/.venv/bin/python3

import asyncio
import os
import sys

# Python 3.14 compatibility: Pyrogram expects a current event loop at import time.
loop = asyncio.new_event_loop()
asyncio.set_event_loop(loop)

from pyrogram import Client

from tgfuse.config.config import Config
from tgfuse.funcs.upload import send_document_from_path

async def main():
    path = os.path.abspath(sys.argv[1]) 

    chat_id_env = os.environ.get("CHAT_ID", "").strip() 
    if not chat_id_env: 
        raise RuntimeError("CHAT_ID environment variable is not set") 

    chat_id = int(chat_id_env)

    if not os.path.isfile(path):
        raise FileNotFoundError(path)

    async with Client(
        "tgfs_user_session",
        api_id=int(Config.tg_id),
        api_hash=Config.tg_hash,
        bot_token=Config.tg_token or None,
    ) as app:
        message = await send_document_from_path(
            app,
            chat_id,
            path,
            os.path.basename(path),
            os.path.getsize(path),
        )

        if message:
            print(f"Uploaded: message_id={message.id}")
        else:
            raise RuntimeError("Telegram returned no message")

if __name__ == "__main__":
    try:
        loop.run_until_complete(main())
    finally:
        loop.close()
        asyncio.set_event_loop(None)
