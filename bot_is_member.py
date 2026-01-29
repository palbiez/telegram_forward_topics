#!/usr/bin/env python3
"""diagnose_forward.py

Diagnose helper to investigate "message to forward not found" errors.

Requirements:
- aiogram
- telethon
- aiohttp
- tgd_config.py in same path with api_id, api_hash, session, bot_token, SOURCE_GROUPS

Usage:
    python diagnose_forward.py
"""

from __future__ import annotations

import asyncio
import json
import logging
from pathlib import Path
from typing import List

import aiohttp
from aiogram import Bot
from aiogram.exceptions import TelegramBadRequest
from telethon import TelegramClient
from telethon.errors import FloodWaitError

# config import (your existing config)
import tgd_config as cfg

# config values (fallbacks)
API_ID = getattr(cfg, "api_id", None)
API_HASH = getattr(cfg, "api_hash", None)
SESSION = getattr(cfg, "session", "user_session")
BOT_TOKEN = getattr(cfg, "bot_token", None)
SOURCE_GROUPS = getattr(cfg, "SOURCE_GROUPS", []) or []
LOG_DIR = getattr(cfg, "LOG_DIR", ".")
LOG_LEVEL = getattr(cfg, "LOG_LEVEL", "INFO")

# Which message ids to check (from your request)
CHECK_MSG_IDS = []

# Logging
LOG_PATH = Path(LOG_DIR) / "diagnose_forward.log"
LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
logging.basicConfig(
    level=getattr(logging, str(LOG_LEVEL).upper(), logging.INFO),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    handlers=[logging.FileHandler(LOG_PATH, encoding="utf-8"), logging.StreamHandler()],
)
LOG = logging.getLogger("diagnose_forward")


async def probe_forward_api(bot_token: str, from_chat_id: int, to_chat_id: int, message_id: int) -> dict:
    """Call Bot API forwardMessage directly and return parsed JSON response."""
    url = f"https://api.telegram.org/bot{bot_token}/forwardMessage"
    payload = {"chat_id": int(to_chat_id), "from_chat_id": int(from_chat_id), "message_id": int(message_id)}
    LOG.debug("Probe forward API payload: %s", payload)
    async with aiohttp.ClientSession() as session:
        async with session.post(url, json=payload) as resp:
            text = await resp.text()
            try:
                data = json.loads(text)
            except Exception:
                data = {"raw": text}
            return {"status": resp.status, "response": data}


async def main():
    LOG.info("Starting diagnosis script")

    if not API_ID or not API_HASH:
        LOG.error("API_ID/API_HASH missing in tgd_config.py. Telethon checks will fail without them.")
    if not BOT_TOKEN:
        LOG.error("BOT_TOKEN missing in tgd_config.py. aiogram checks will fail.")
        return

    if not SOURCE_GROUPS:
        LOG.error("SOURCE_GROUPS missing/empty in tgd_config.py. Please set at least one source group.")
        return

    # choose first source (you can adjust)
    source_ref = SOURCE_GROUPS[0]
    LOG.info("Using source: %s", source_ref)

    # start Telethon user client (for raw message inspection)
    telethon_client = TelegramClient(SESSION or "user_session", API_ID, API_HASH)
    await telethon_client.start()
    LOG.info("Telethon client started (session=%s)", SESSION)

    # start aiogram bot
    bot = Bot(token=BOT_TOKEN)
    me = await bot.get_me()
    bot_user_id = int(getattr(me, "id"))
    LOG.info("Bot identity: id=%s username=%s", bot_user_id, getattr(me, "username", None))

    # resolve source raw id via Telethon
    try:
        src_ent = await telethon_client.get_entity(source_ref)
        raw_src_id = int(getattr(src_ent, "id"))
        # Bot API style chat id (supergroup/channel) typically uses -100 prefix
        bot_src_chat_id = int(f"-100{raw_src_id}")
        LOG.info("Resolved source entity: raw_id=%s bot_api_chat_id=%s", raw_src_id, bot_src_chat_id)
    except Exception as e:
        LOG.exception("Failed to resolve source entity '%s': %s", source_ref, e)
        await telethon_client.disconnect()
        await bot.session.close()
        return

    # 1) getChatMember: check bot membership + privileges in source chat
    try:
        LOG.info("Checking bot membership in source via aiogram.get_chat_member...")
        member = await bot.get_chat_member(chat_id=bot_src_chat_id, user_id=bot_user_id)
        # member object details vary by aiogram version; dump relevant fields
        member_dict = {}
        for attr in ("status", "user", "is_member", "can_post_messages", "can_edit_messages",
                     "can_delete_messages", "can_invite_users", "can_restrict_members", "can_promote_members",
                     "can_pin_messages", "can_manage_topics", "can_send_messages"):
            member_dict[attr] = getattr(member, attr, None)
        LOG.info("getChatMember result: %s", member_dict)
    except TelegramBadRequest as e:
        LOG.error("getChatMember failed (BadRequest): %s", e)
    except Exception as e:
        LOG.exception("getChatMember unexpected error: %s", e)

    # 2) Attempt to fetch the raw message objects via Telethon for each message id
    LOG.info("Probing Telethon for message ids: %s", CHECK_MSG_IDS)
    raw_src_for_telethon = raw_src_id  # Telethon expects raw id (positive)
    for mid in CHECK_MSG_IDS:
        try:
            LOG.debug("Telethon: fetching message id=%s from raw_src=%s", mid, raw_src_for_telethon)
            msgs = await telethon_client.get_messages(entity=raw_src_for_telethon, ids=[int(mid)])
            if not msgs:
                LOG.warning("Telethon: message %s not found (returned empty)", mid)
                continue
            m = msgs[0]
            # extract informative fields
            info = {
                "id": getattr(m, "id", None),
                "date": getattr(getattr(m, "date", None), "isoformat", lambda: None)(),
                "message_thread_id": getattr(m, "message_thread_id", None),
                "reply_to_msg_id": getattr(getattr(m, "reply_to", None), "reply_to_msg_id", None)
                if getattr(m, "reply_to", None) else None,
                "_": getattr(m, "_", None),
                "has_media": getattr(m, "media", None) is not None,
            }
            LOG.info("Telethon message probe id=%s -> %s", mid, info)
        except FloodWaitError as e:
            LOG.warning("Telethon FloodWait encountered while fetching %s: sleeping %ss", mid, int(e.seconds))
            await asyncio.sleep(int(e.seconds) + 1)
        except Exception as e:
            LOG.exception("Telethon get_messages failed for id=%s: %s", mid, e)

    # 3) Attempt raw Bot API forwardMessage probe (HTTP) and aiogram.forward_message
    #    Use the same from_chat_id and a safe destination (we reuse source as destination for probe if not provided).
    dest_chat_id = bot_src_chat_id  # safe: try forwarding into same chat (bot must be member) OR could be target
    LOG.info("Probing forwardMessage API for the message ids against from_chat_id=%s dest_chat_id=%s", bot_src_chat_id, dest_chat_id)

    for mid in CHECK_MSG_IDS:
        try:
            resp = await probe_forward_api(BOT_TOKEN, bot_src_chat_id, dest_chat_id, int(mid))
            LOG.info("Raw forwardMessage HTTP result for mid=%s: http_status=%s response=%s", mid, resp.get("status"), json.dumps(resp.get("response"), ensure_ascii=False))
        except Exception as e:
            LOG.exception("probe_forward_api failed for id=%s: %s", mid, e)

        # also attempt aiogram wrapper call to capture wrapper exceptions
        try:
            LOG.debug("Attempting aiogram.Bot.forward_message for mid=%s (this uses the Bot API via aiogram wrapper)", mid)
            await bot.forward_message(chat_id=int(dest_chat_id), from_chat_id=int(bot_src_chat_id), message_id=int(mid))
            LOG.info("aiogram forward_message reported success for mid=%s (unexpected)", mid)
        except TelegramBadRequest as e:
            LOG.error("aiogram forward_message TelegramBadRequest for mid=%s: %s", mid, e)
            # try to extract description if possible from exception
            try:
                LOG.debug("aiogram exception repr: %r", e)
            except Exception:
                pass
        except Exception as e:
            LOG.exception("aiogram forward_message unexpected exception for mid=%s: %s", mid, e)

    # 4) Extra: list chat administrators (aiogram) to confirm bot role and other admins
    try:
        LOG.info("Listing chat administrators (get_chat_administrators)...")
        admins = await bot.get_chat_administrators(chat_id=bot_src_chat_id)
        LOG.info("Found %s admins in source chat (showing limited info)...", len(admins))
        for a in admins:
            LOG.debug("admin: user=%s status=%s", getattr(getattr(a, "user", None), "id", None), getattr(a, "status", None))
    except Exception as e:
        LOG.exception("Failed to fetch chat administrators: %s", e)

    # close clients
    try:
        await telethon_client.disconnect()
    except Exception:
        pass
    try:
        await bot.session.close()
    except Exception:
        pass

    LOG.info("Diagnosis complete. Check %s for logs.", LOG_PATH)


if __name__ == "__main__":
    asyncio.run(main())
