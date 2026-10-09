#!/usr/bin/env python3
"""Small diagnostic for Bot API topic forwarding.

Values are read from environment variables so tokens and chat IDs are not stored
in source control.
"""

import asyncio
import os

from aiogram import Bot


async def main() -> None:
    bot_token = os.environ["BOT_TOKEN"]
    chat_id = int(os.environ["CHAT_ID"])
    topic_id = int(os.environ["MESSAGE_THREAD_ID"])
    message_id = int(os.environ["MESSAGE_ID"])

    bot = Bot(bot_token)
    try:
        await bot.forward_message(
            chat_id=chat_id,
            from_chat_id=chat_id,
            message_id=message_id,
            message_thread_id=topic_id,
        )
    finally:
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
