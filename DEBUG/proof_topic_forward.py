# proof_topic_forward.py
from aiogram import Bot
import asyncio

BOT_TOKEN = "8524803679:AAFNHsav9bPNrHEeIKFYI9Hb62d9zv5rB_M"
CHAT_ID = -1002324796452
TOPIC_ID = 743      # z. B. "Zoo"
ANY_MSG_ID = 17458 # eine bekannte Message aus dem Topic

async def main():
    bot = Bot(BOT_TOKEN)
    await bot.forward_message(
        chat_id=CHAT_ID,
        from_chat_id=CHAT_ID,
        message_id=ANY_MSG_ID,
        message_thread_id=TOPIC_ID,
    )
    await bot.session.close()

asyncio.run(main())
