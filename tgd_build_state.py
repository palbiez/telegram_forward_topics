#!/usr/bin/env python3
"""
tgd_build_state.py

Builds a state.json describing mappings between source forum topics and
target forum topics (for later bulk-forward via Bot API).

Behavior:
- Robust handling of Telethon GetForumTopicsRequest signature mismatches.
- Normalise/validate topic ids and skip invalid topics (avoid topic id 0).
- When no anchor/placeholder message exists in the target topic, create one
  and store its id in state.json (no additional flag required).
- Use aiogram 3.x conventions (aiogram.exceptions).
- Respect tgd_config.py variable names for configuration.
- Support richer DEBUG logging when LOG_LEVEL is set to DEBUG in config.

Notes:
- The bot must be admin with `can_manage_topics` / `can_send_messages` to create topics and messages.
- The script is conservative with retries and FloodWait handling.
"""

from __future__ import annotations

import asyncio
import json
import logging
import random
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from telethon import TelegramClient
from telethon.tl.functions.messages import GetForumTopicsRequest
from telethon.errors import FloodWaitError

from aiogram import Bot
from aiogram.methods.create_forum_topic import CreateForumTopic
from aiogram.methods.send_message import SendMessage
from aiogram.exceptions import TelegramBadRequest, TelegramNetworkError, TelegramRetryAfter

# import configuration module (user provided tgd_config.py)
import tgd_config as cfg

# preferred names from tgd_config.py (use getattr to allow sensible default fallbacks)
api_id = getattr(cfg, "api_id", None)
api_hash = getattr(cfg, "api_hash", None)
session = getattr(cfg, "session", "user_session")
bot_token = getattr(cfg, "bot_token", None)
STATE_FILE = getattr(cfg, "STATE_FILE", getattr(cfg, "state_file", "state.json"))
TARGET_GROUP = getattr(cfg, "TARGET_GROUP", None)
SOURCE_GROUPS = getattr(cfg, "SOURCE_GROUPS", []) or []
LOG_DIR = getattr(cfg, "LOG_DIR", "logs")
LOG_LEVEL = getattr(cfg, "LOG_LEVEL", "INFO")
FLOODWAIT_BUFFER = getattr(cfg, "FLOODWAIT_BUFFER", 5)

# log file
LOG_PATH = Path(LOG_DIR) / "tgd_build_state.log"
LOG_PATH.parent.mkdir(parents=True, exist_ok=True)

# configure logging
logging.basicConfig(
    level=getattr(logging, str(LOG_LEVEL).upper(), logging.INFO),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    handlers=[
        logging.FileHandler(LOG_PATH, encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
LOG = logging.getLogger("tgd_build_state")

STATE_PATH = Path(STATE_FILE or "state.json")


def _safe_int(v: Any) -> Optional[int]:
    try:
        if v is None:
            return None
        return int(v)
    except Exception:
        return None


def _extract_topic_id(obj: Any) -> Optional[int]:
    """
    Robustly extract a topic id from a Telethon/aiogram object or dict.
    Accepts attribute names commonly used across versions.
    """
    # object attributes to try (approximate)
    for attr in ("topic_id", "id", "topic", "top_id", "message_thread_id", "reply_to_top_id"):
        if hasattr(obj, attr):
            try:
                v = getattr(obj, attr)
                if v is None:
                    continue
                return _safe_int(v)
            except Exception:
                continue
    # dict-like fallback
    if isinstance(obj, dict):
        for key in ("topic_id", "id", "top_id", "message_thread_id", "reply_to_top_id"):
            if key in obj:
                return _safe_int(obj.get(key))
    return None


async def resolve_chat_id(client: TelegramClient, ref: str) -> int:
    """
    Resolve a t.me link or username to a Bot-API-style chat id (-100...).
    Returns int(-100<raw_id>).
    """
    ent = await client.get_entity(ref)
    raw = int(getattr(ent, "id"))
    return int(f"-100{raw}")


async def get_forum_topics_robust(client: TelegramClient, src_ent: Any) -> List[Any]:
    """
    Call GetForumTopicsRequest robustly across Telethon versions and return list of topic items.
    """
    try:
        # Preferred full-argument call (works with many Telethon builds)
        resp = await client(
            GetForumTopicsRequest(peer=src_ent, offset_date=0, offset_id=0, offset_topic=0, limit=100)
        )
        topics = getattr(resp, "topics", None) or []
        return list(topics)
    except TypeError as e:
        LOG.debug("GetForumTopicsRequest signature mismatch: %s - trying fallback", e)
        # fallback signatures attempted
        try:
            resp = await client(GetForumTopicsRequest(src_ent))
            topics = getattr(resp, "topics", None) or []
            return list(topics)
        except Exception as e2:
            LOG.debug("Fallback GetForumTopicsRequest(peer) failed: %s", e2)
            # last attempt: convenience helper if present
            try:
                helper = getattr(client, "get_forum_topics", None)
                if callable(helper):
                    resp = await helper(src_ent)
                    if hasattr(resp, "topics"):
                        return list(getattr(resp, "topics") or [])
                    if isinstance(resp, list):
                        return resp
            except Exception as e3:
                LOG.debug("Helper get_forum_topics failed: %s", e3)
    except Exception as e:
        LOG.warning("GetForumTopicsRequest unexpected failure: %s", e)
    return []


async def create_target_topic_and_anchor_with_retry(
    bot: Optional[Bot],
    target_chat_bot_id: int,
    topic_name: str,
    placeholder_text: str,
    max_attempts: int = 6,
) -> Tuple[Optional[int], Optional[int]]:
    """
    Create a forum topic (if possible) and post a placeholder message inside it.
    Returns (created_topic_thread_id, placeholder_message_id).
    On failure returns (None, None).
    Respects TelegramRetryAfter and network errors.
    """
    if not bot:
        LOG.warning("No bot configured; cannot create target topic '%s' in %s", topic_name, target_chat_bot_id)
        return None, None

    attempt = 0
    base_sleep = 1.0
    while attempt < max_attempts:
        attempt += 1
        try:
            LOG.debug("Creating forum topic in %s: '%s' (attempt %s/%s)", target_chat_bot_id, topic_name, attempt, max_attempts)

            # Try direct wrapper if available
            created = None
            try:
                # prefer object-style call if available
                if hasattr(bot, "create_forum_topic"):
                    created = await bot.create_forum_topic(chat_id=int(target_chat_bot_id), name=topic_name)
                else:
                    # fallback to raw method wrapper
                    created = await bot(CreateForumTopic(chat_id=int(target_chat_bot_id), name=topic_name))
            except Exception as e:
                # some aiogram builds raise TelegramBadRequest / TypeError - bubble up for handling below
                raise

            # extract topic id
            created_topic_id = None
            if created is not None:
                if hasattr(created, "message_thread_id"):
                    created_topic_id = _safe_int(getattr(created, "message_thread_id"))
                elif hasattr(created, "topic_id"):
                    created_topic_id = _safe_int(getattr(created, "topic_id"))
                elif isinstance(created, dict):
                    created_topic_id = _safe_int(created.get("message_thread_id") or created.get("topic_id"))
            LOG.debug("CreateForumTopic response topic_id=%s", created_topic_id)

            placeholder_msg_id = None
            if created_topic_id:
                # send placeholder message inside the created topic
                send_attempt = 0
                while send_attempt < 5:
                    send_attempt += 1
                    try:
                        LOG.debug("Sending placeholder into topic %s/%s (attempt %s)", target_chat_bot_id, created_topic_id, send_attempt)
                        if hasattr(bot, "send_message"):
                            sent = await bot.send_message(chat_id=int(target_chat_bot_id), text=placeholder_text, message_thread_id=int(created_topic_id))
                        else:
                            sent = await bot(SendMessage(chat_id=int(target_chat_bot_id), text=placeholder_text, message_thread_id=int(created_topic_id)))
                        # extract message id from response
                        if hasattr(sent, "message_id"):
                            placeholder_msg_id = _safe_int(getattr(sent, "message_id"))
                        elif hasattr(sent, "message_id"):  # redundant but explicit
                            placeholder_msg_id = _safe_int(getattr(sent, "message_id"))
                        elif isinstance(sent, dict) and "message_id" in sent:
                            placeholder_msg_id = _safe_int(sent["message_id"])
                        else:
                            # some wrappers return 'message' object in .result or raw dict; best-effort
                            try:
                                placeholder_msg_id = _safe_int(getattr(sent, "id", None) or sent.get("id") if isinstance(sent, dict) else None)
                            except Exception:
                                placeholder_msg_id = None
                        LOG.debug("Placeholder created message_id=%s", placeholder_msg_id)
                        break
                    except Exception as e:
                        # handle rate limit on sending
                        if isinstance(e, TelegramRetryAfter):
                            sleep_s = int(getattr(e, "retry_after", 5)) + int(FLOODWAIT_BUFFER)
                            LOG.warning("Bot API rate-limited while sending placeholder: retry_after=%s; sleeping %ss", getattr(e, "retry_after", None), sleep_s)
                            await asyncio.sleep(sleep_s)
                            continue
                        if isinstance(e, TelegramNetworkError):
                            backoff = min(60.0, base_sleep * (2 ** send_attempt)) + random.random()
                            LOG.warning("Network error while sending placeholder (attempt %s): %s; sleeping %.1fs", send_attempt, e, backoff)
                            await asyncio.sleep(backoff)
                            continue
                        LOG.warning("Failed to send placeholder message into created topic (attempt %s): %s", send_attempt, e)
                        break

            # success (maybe placeholder_msg_id is None but topic exists)
            return created_topic_id, placeholder_msg_id

        except TelegramRetryAfter as e:
            sleep_s = int(getattr(e, "retry_after", 5)) + int(FLOODWAIT_BUFFER)
            LOG.warning("Bot API rate-limited while creating topic: retry_after=%s; sleeping %ss", getattr(e, "retry_after", None), sleep_s)
            await asyncio.sleep(sleep_s)
            continue
        except TelegramNetworkError as e:
            backoff = min(60.0, base_sleep * (2 ** attempt)) + random.random()
            LOG.warning("Network error creating topic (attempt %s): %s; sleeping %.1fs", attempt, e, backoff)
            await asyncio.sleep(backoff)
            continue
        except TelegramBadRequest as e:
            LOG.warning("Bot API rejected CreateForumTopic: %s", e)
            # likely unrecoverable for this topic; return failure
            return None, None
        except Exception as e:
            LOG.exception("Unexpected error while creating topic '%s' in %s: %s", topic_name, target_chat_bot_id, e)
            return None, None

    LOG.error("Exceeded max attempts (%s) creating topic '%s' in target %s", max_attempts, topic_name, target_chat_bot_id)
    return None, None


async def ensure_placeholder_for_target_topic(
    bot: Optional[Bot],
    client: TelegramClient,
    target_bot_chat_id: int,
    desired_topic_id: int,
    source_title: str,
) -> Optional[int]:
    """
    Ensure there is a placeholder message for a given desired_topic_id in the target chat.
    Return the message id of the placeholder (existing or newly created), or None on failure.
    """
    # Try to fetch the message by id first (some setups store top_message_id as topic id)
    try:
        raw_target = int(str(target_bot_chat_id).lstrip("-"))
        # Telethon get_messages supports ids as int or list
        msg = await client.get_messages(entity=raw_target, ids=desired_topic_id)
        if msg:
            # msg can be Message or list; normalize
            if hasattr(msg, "__len__") and not isinstance(msg, dict):
                candidate = msg[0] if len(msg) > 0 else None
            else:
                candidate = msg
            if candidate and getattr(candidate, "id", None):
                LOG.debug("Found existing message id=%s in target %s", getattr(candidate, "id"), target_bot_chat_id)
                return int(getattr(candidate, "id"))
    except FloodWaitError as e:
        sleep_s = int(getattr(e, "seconds", 0)) + int(FLOODWAIT_BUFFER)
        LOG.warning("Telethon FloodWait while fetching desired_topic_id=%s in %s: sleeping %ss", desired_topic_id, target_bot_chat_id, sleep_s)
        await asyncio.sleep(sleep_s)
    except Exception as e:
        LOG.debug("Could not fetch message id %s in target %s: %s", desired_topic_id, target_bot_chat_id, e)

    # If not found and bot available, create a forum topic and placeholder message
    if not bot:
        LOG.warning("No bot configured: cannot create placeholder for target_topic=%s in %s", desired_topic_id, target_bot_chat_id)
        return None

    # create a topic named exactly as source_title; placeholder message inside will be the anchor
    topic_name = str(source_title or f"topic-{desired_topic_id}")
    placeholder_text = f"Migration Anchor - {topic_name}"
    LOG.info("Creating forum topic in target %s: %s", target_bot_chat_id, topic_name)

    created_topic_id, placeholder_msg_id = await create_target_topic_and_anchor_with_retry(
        bot=bot,
        target_chat_bot_id=int(target_bot_chat_id),
        topic_name=topic_name,
        placeholder_text=placeholder_text,
    )

    if created_topic_id:
        # if placeholder created, return message id or created_topic_id as fallback
        return int(placeholder_msg_id) if placeholder_msg_id else int(created_topic_id)

    LOG.warning("Could not create or determine placeholder for target_topic=%s in %s", desired_topic_id, target_bot_chat_id)
    return None


async def main():
    LOG.info("Starting tgd_build_state")

    if api_id is None or api_hash is None:
        LOG.error("api_id/api_hash not found in tgd_config.py; aborting")
        raise SystemExit("Missing api_id/api_hash in configuration")

    client = TelegramClient(session or "user_session", api_id, api_hash)
    bot: Optional[Bot] = None
    if bot_token:
        bot = Bot(token=bot_token)

    await client.start()
    LOG.info("Telethon started with session '%s'", session or "user_session")

    try:
        # resolve target group
        if TARGET_GROUP is None:
            LOG.error("TARGET_GROUP not configured in tgd_config.py; aborting")
            raise SystemExit("TARGET_GROUP missing")

        try:
            target_bot_id = await resolve_chat_id(client, TARGET_GROUP)
            LOG.info("Resolved target: %s -> bot_api_id=%s", TARGET_GROUP, target_bot_id)
        except Exception as e:
            LOG.exception("Could not resolve target group %s: %s", TARGET_GROUP, e)
            raise

        state: Dict[str, Any] = {
            "generated_at": int(time.time()),
            "chat_ids": {"target": {"chat_id": int(target_bot_id)}, "sources": []},
            "mappings": {},
        }

        # iterate sources
        for src in SOURCE_GROUPS:
            try:
                src_ent = await client.get_entity(src)
                raw_src_id = int(getattr(src_ent, "id"))
                bot_src_id = int(f"-100{raw_src_id}")
                LOG.info("Resolved source: %s -> raw_id=%s bot_api_id=%s", src, raw_src_id, bot_src_id)
                state["chat_ids"]["sources"].append({"chat_id": int(bot_src_id)})
            except Exception as e:
                LOG.warning("Failed to resolve source %s: %s", src, e)
                continue

            # fetch topics for this source
            topics = await get_forum_topics_robust(client, src_ent)
            LOG.info("Found %s raw topics for source %s", len(topics), src)

            normalized: List[Dict[str, Any]] = []
            for t in topics:
                src_topic_id = _extract_topic_id(t)
                if not src_topic_id or src_topic_id == 0:
                    LOG.debug("Skipping invalid/zero topic id from topic object: %s", t)
                    continue
                # title extraction
                title = None
                try:
                    title = getattr(t, "title", None) or getattr(t, "name", None)
                except Exception:
                    title = None
                title = str(title) if title is not None else f"topic-{src_topic_id}"

                # try to detect top_message id
                top_msg = None
                for cand in ("top_message_id", "top_msg_id", "top_msg", "topic_message_id"):
                    if hasattr(t, cand):
                        top_msg = _safe_int(getattr(t, cand))
                        if top_msg:
                            break
                # dict fallback
                if top_msg is None and isinstance(t, dict):
                    for key in ("top_message_id", "top_msg_id", "top_msg", "topic_message_id"):
                        if key in t:
                            top_msg = _safe_int(t.get(key))
                            if top_msg:
                                break

                normalized.append({"topic_id": int(src_topic_id), "title": title, "top_msg": top_msg})

            LOG.info("Normalized %s topics for source %s", len(normalized), src)

            # for each normalized topic: ensure mapping entry and placeholder
            for nt in normalized:
                source_topic_id = int(nt["topic_id"])
                source_top_message_id = int(nt["top_msg"]) if nt.get("top_msg") else None
                source_title = nt.get("title") or f"topic-{source_topic_id}"

                # default map: same numeric id on target
                target_topic_id = source_topic_id

                # ensure placeholder message exists in target
                placeholder_msg_id = None
                try:
                    placeholder_msg_id = await ensure_placeholder_for_target_topic(
                        bot=bot,
                        client=client,
                        target_bot_chat_id=target_bot_id,
                        desired_topic_id=target_topic_id,
                        source_title=source_title,
                    )
                except Exception as e:
                    LOG.warning("Error ensuring placeholder for target_topic=%s: %s", target_topic_id, e)

                # write mapping into state
                state["mappings"][str(source_topic_id)] = {
                    "source_topic_id": int(source_topic_id),
                    "source_title": source_title,
                    "source_top_message_id": int(source_top_message_id) if source_top_message_id else None,
                    "target_topic_id": int(target_topic_id),
                    "placeholder_msg_id": int(placeholder_msg_id) if placeholder_msg_id else None,
                    "target_top_message": int(placeholder_msg_id) if placeholder_msg_id else None,
                    "source_chat_id": bot_src_id,
                    "source_thread_id_discovered": None,
                }

                LOG.info(
                    "Mapping created: src_topic=%s title=%s -> target_topic=%s placeholder_msg=%s",
                    source_topic_id,
                    source_title,
                    target_topic_id,
                    placeholder_msg_id,
                )

            # persist after each source
            try:
                STATE_PATH.write_text(json.dumps(state, indent=2), encoding="utf-8")
                LOG.info("Wrote state.json: %s", STATE_PATH)
            except Exception as e:
                LOG.warning("Failed to write state.json: %s", e)

        # final persist
        state["generated_at"] = int(time.time())
        try:
            STATE_PATH.write_text(json.dumps(state, indent=2), encoding="utf-8")
            LOG.info("Final state.json written: %s", STATE_PATH)
        except Exception as e:
            LOG.warning("Failed to write final state.json: %s", e)

    finally:
        try:
            await client.disconnect()
        except Exception:
            pass
        if bot:
            try:
                await bot.session.close()
            except Exception:
                pass


if __name__ == "__main__":
    asyncio.run(main())
