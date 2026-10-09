#!/usr/bin/env python3
"""
tgd_build_state.py (multitarget, placeholders-per-target)

Patches applied: - avoid backfilling source_top_message_id from target placeholders
- attempt discovery of source_thread_id via fetching representative messages
- preserve existing behavior and update state.json with discovered fields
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
# accept both single TARGET_GROUP (compat) and TARGET_GROUPS list
TARGET_GROUPS = getattr(cfg, "TARGET_GROUPS", None) or getattr(cfg, "TARGET_GROUP", None)
if isinstance(TARGET_GROUPS, (str, bytes)):
    TARGET_GROUPS = [TARGET_GROUPS]
TARGET_GROUPS = TARGET_GROUPS or []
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
    for attr in ("topic_id", "id", "topic", "top_id", "message_thread_id", "reply_to_top_id"):
        if hasattr(obj, attr):
            try:
                v = getattr(obj, attr)
                if v is None:
                    continue
                return _safe_int(v)
            except Exception:
                continue
    if isinstance(obj, dict):
        for key in ("topic_id", "id", "top_id", "message_thread_id", "reply_to_top_id"):
            if key in obj:
                return _safe_int(obj.get(key))
    return None


async def resolve_chat_id(client: TelegramClient, ref: str) -> int:
    ent = await client.get_entity(ref)
    raw = int(getattr(ent, "id"))
    return int(f"-100{raw}")


async def get_forum_topics_robust(client: TelegramClient, src_ent: Any) -> List[Any]:
    try:
        resp = await client(
            GetForumTopicsRequest(peer=src_ent, offset_date=0, offset_id=0, offset_topic=0, limit=100)
        )
        topics = getattr(resp, "topics", None) or []
        return list(topics)
    except TypeError as e:
        LOG.debug("GetForumTopicsRequest signature mismatch: %s - trying fallback", e)
        try:
            resp = await client(GetForumTopicsRequest(src_ent))
            topics = getattr(resp, "topics", None) or []
            return list(topics)
        except Exception as e2:
            LOG.debug("Fallback GetForumTopicsRequest(peer) failed: %s", e2)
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


async def build_existing_target_topics_map(client: TelegramClient, target_ref: str) -> Dict[str, Tuple[int, Optional[int]]]:
    try:
        target_ent = await client.get_entity(target_ref)
    except Exception as e:
        LOG.warning("Could not resolve target entity for existing-topic scan: %s", e)
        return {}

    topics = await get_forum_topics_robust(client, target_ent)
    m: Dict[str, Tuple[int, Optional[int]]] = {}
    for t in topics:
        try:
            title = getattr(t, "title", None) or getattr(t, "name", None)
        except Exception:
            title = None
        title = str(title) if title is not None else None
        if not title:
            continue
        thread_id = _extract_topic_id(t)
        top_msg = None
        for cand in ("top_message_id", "top_msg_id", "top_msg", "topic_message_id"):
            if hasattr(t, cand):
                top_msg = _safe_int(getattr(t, cand))
                if top_msg:
                    break
        if top_msg is None and isinstance(t, dict):
            for key in ("top_message_id", "top_msg_id", "top_msg", "topic_message_id"):
                if key in t:
                    top_msg = _safe_int(t.get(key))
                    if top_msg:
                        break
        if thread_id:
            m[title] = (int(thread_id), int(top_msg) if top_msg else None)
    LOG.debug("Existing target topics discovered: %s", list(m.keys()))
    return m


async def create_target_topic_and_anchor_with_retry(
    bot: Optional[Bot],
    target_chat_bot_id: int,
    topic_name: str,
    placeholder_text: str,
    max_attempts: int = 6,
) -> Tuple[Optional[int], Optional[int]]:
    if not bot:
        LOG.warning("No bot configured; cannot create target topic '%s' in %s", topic_name, target_chat_bot_id)
        return None, None

    attempt = 0
    base_sleep = 1.0
    while attempt < max_attempts:
        attempt += 1
        try:
            LOG.debug("Creating forum topic in %s: '%s' (attempt %s/%s)", target_chat_bot_id, topic_name, attempt, max_attempts)
            created = None
            try:
                if hasattr(bot, "create_forum_topic"):
                    created = await bot.create_forum_topic(chat_id=int(target_chat_bot_id), name=topic_name)
                else:
                    created = await bot(CreateForumTopic(chat_id=int(target_chat_bot_id), name=topic_name))
            except Exception:
                raise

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
                send_attempt = 0
                while send_attempt < 5:
                    send_attempt += 1
                    try:
                        LOG.debug("Sending placeholder into topic %s/%s (attempt %s)", target_chat_bot_id, created_topic_id, send_attempt)
                        if hasattr(bot, "send_message"):
                            sent = await bot.send_message(chat_id=int(target_chat_bot_id), text=placeholder_text, message_thread_id=int(created_topic_id))
                        else:
                            sent = await bot(SendMessage(chat_id=int(target_chat_bot_id), text=placeholder_text, message_thread_id=int(created_topic_id)))
                        if hasattr(sent, "message_id"):
                            placeholder_msg_id = _safe_int(getattr(sent, "message_id"))
                        elif isinstance(sent, dict) and "message_id" in sent:
                            placeholder_msg_id = _safe_int(sent["message_id"])
                        else:
                            try:
                                placeholder_msg_id = _safe_int(getattr(sent, "id", None) or sent.get("id") if isinstance(sent, dict) else None)
                            except Exception:
                                placeholder_msg_id = None
                        LOG.debug("Placeholder created message_id=%s", placeholder_msg_id)
                        break
                    except TelegramRetryAfter as e:
                        sleep_s = int(getattr(e, "retry_after", 5)) + int(FLOODWAIT_BUFFER)
                        LOG.warning("Bot API rate-limited while sending placeholder: retry_after=%s; sleeping %ss", getattr(e, "retry_after", None), sleep_s)
                        await asyncio.sleep(sleep_s)
                        continue
                    except TelegramNetworkError as e:
                        backoff = min(60.0, base_sleep * (2 ** send_attempt)) + random.random()
                        LOG.warning("Network error while sending placeholder (attempt %s): %s; sleeping %.1fs", send_attempt, e, backoff)
                        await asyncio.sleep(backoff)
                        continue
                    except Exception as e:
                        LOG.warning("Failed to send placeholder message into created topic (attempt %s): %s", send_attempt, e)
                        break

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
    if int(desired_topic_id) == 1:
        LOG.info("Skipping creation/check for topic id 1 (unthreaded) in target %s", target_bot_chat_id)
        return None

    try:
        raw_target = int(str(target_bot_chat_id).lstrip("-"))
        msg = await client.get_messages(entity=raw_target, ids=desired_topic_id)
        if msg:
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

    if not bot:
        LOG.warning("No bot configured: cannot create placeholder for target_topic=%s in %s", desired_topic_id, target_bot_chat_id)
        return None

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
        return int(placeholder_msg_id) if placeholder_msg_id else int(created_topic_id)

    LOG.warning("Could not create or determine placeholder for target_topic=%s in %s", desired_topic_id, target_bot_chat_id)
    return None


def choose_target_for_topic(source_topic_id: int, target_bot_ids: List[int]) -> int:
    """
    Deterministic assignment: stable hash modulo number of targets.
    Returns the chosen target_bot_id.
    """
    if not target_bot_ids:
        raise ValueError("No targets available for assignment")
    idx = (hash(int(source_topic_id)) & 0x7FFFFFFF) % len(target_bot_ids)
    return int(target_bot_ids[idx])


async def send_placeholder_with_retries(bot: Bot, chat_id: int, thread_id: int, text: str, max_attempts: int = 6) -> Optional[int]:
    """
    Send a placeholder message into `chat_id` / `thread_id` with retries and
    FloodWait/Network backoff handling. Returns message_id on success or None.
    """
    attempt = 0
    base_sleep = 1.0
    while attempt < max_attempts:
        attempt += 1
        try:
            sent = await bot.send_message(chat_id=int(chat_id), text=text, message_thread_id=int(thread_id))
            # extract message id if possible
            msgid = _safe_int(getattr(sent, "message_id", None)) if sent else None
            LOG.info("Sent placeholder to %s thread %s -> message_id=%s (attempt %s/%s)", chat_id, thread_id, msgid, attempt, max_attempts)
            # short pause to avoid tight bursts
            await asyncio.sleep(0.15)
            return int(msgid) if msgid else None
        except TelegramRetryAfter as e:
            retry_after = int(getattr(e, "retry_after", 5))
            sleep_s = retry_after + int(FLOODWAIT_BUFFER)
            LOG.warning("Bot API rate-limited while sending placeholder to %s thread %s: retry_after=%s. Sleeping %ss (attempt %s/%s)",
                        chat_id, thread_id, retry_after, sleep_s, attempt, max_attempts)
            await asyncio.sleep(sleep_s)
            continue
        except TelegramNetworkError as e:
            backoff = min(60.0, base_sleep * (2 ** attempt)) + random.random()
            LOG.warning("Network error while sending placeholder to %s thread %s (attempt %s): %s; sleeping %.1fs",
                        chat_id, thread_id, attempt, e, backoff)
            await asyncio.sleep(backoff)
            continue
        except Exception as e:
            # best-effort: if exception exposes retry_after attribute, respect it
            retry_after = getattr(e, "retry_after", None) or getattr(e, "seconds", None)
            if retry_after:
                sleep_s = int(retry_after) + int(FLOODWAIT_BUFFER)
                LOG.warning("Could not send placeholder to %s thread %s: %s. Will sleep %s s (attempt %s/%s).",
                            chat_id, thread_id, e, sleep_s, attempt, max_attempts)
                await asyncio.sleep(sleep_s)
                continue
            LOG.warning("Failed to send placeholder to %s thread %s on attempt %s: %s; sleeping 1s", chat_id, thread_id, attempt, e)
            await asyncio.sleep(1.0)
            continue
    LOG.error("Exceeded max attempts (%s) sending placeholder to %s thread %s", max_attempts, chat_id, thread_id)
    return None


async def discover_source_thread_id(client: TelegramClient, raw_src_id: int, topic_id: int, top_msg_id: Optional[int]) -> Optional[int]:
    """Try to discover the message_thread_id for a source topic by probing messages.
    Returns an integer thread id if discovered, else None.
    """
    try:
        # If top_msg_id is present, fetch it and inspect message_thread_id
        if top_msg_id:
            try:
                m = await client.get_messages(entity=raw_src_id, ids=top_msg_id)
                candidate = m[0] if hasattr(m, "__len__") and len(m) > 0 else m
                mtid = getattr(candidate, "message_thread_id", None) if candidate else None
                if mtid:
                    return int(mtid)
            except Exception:
                pass

        # fallback: try to fetch a single message by iterating with message_thread_id if supported
        try:
            async for msg in client.iter_messages(entity=raw_src_id, message_thread_id=topic_id, limit=1):
                mtid = getattr(msg, "message_thread_id", None)
                if mtid:
                    return int(mtid)
        except Exception:
            # iter_messages may not accept message_thread_id in this Telethon build; ignore
            pass

        # last resort: fetch latest messages and look for reply_to_top_id or message_thread_id matching topic anchor
        async for msg in client.iter_messages(entity=raw_src_id, limit=50):
            mtid = getattr(msg, "message_thread_id", None)
            if mtid:
                # crude heuristic: if message_thread_id == topic_id or reply_to_top matches, accept
                if int(mtid) == int(topic_id):
                    return int(mtid)
                rt = getattr(msg, "reply_to", None)
                if rt:
                    rtop = getattr(rt, "reply_to_top_id", None) or getattr(rt, "reply_to_msg_id", None)
                    if rtop and int(rtop) == int(topic_id):
                        return int(mtid)
        return None
    except Exception as e:
        LOG.debug("discover_source_thread_id failed for src=%s topic=%s: %s", raw_src_id, topic_id, e)
        return None


async def main():
    LOG.info("Starting tgd_build_state (multitarget, patched)")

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
        if not TARGET_GROUPS:
            LOG.error("No TARGET_GROUPS configured in tgd_config.py; aborting")
            raise SystemExit("TARGET_GROUPS missing")

        resolved_targets: List[Dict[str, Any]] = []
        for tg in TARGET_GROUPS:
            try:
                bot_id = await resolve_chat_id(client, tg)
                LOG.info("Resolved target: %s -> bot_api_id=%s", tg, bot_id)
                resolved_targets.append({"ref": tg, "bot_chat_id": int(bot_id)})
            except Exception as e:
                LOG.warning("Could not resolve target %s: %s", tg, e)

        if not resolved_targets:
            LOG.error("No targets resolved successfully; aborting")
            raise SystemExit("No targets resolved")

        # build existing topics map per target
        per_target_existing: Dict[int, Dict[str, Tuple[int, Optional[int]]]] = {}
        for tgt in resolved_targets:
            try:
                per_target_existing[tgt["bot_chat_id"]] = await build_existing_target_topics_map(client, tgt["ref"])
            except Exception as e:
                LOG.warning("Failed to enumerate topics for target %s: %s", tgt, e)
                per_target_existing[tgt["bot_chat_id"]] = {}

        # ensure placeholders for existing topics on each target (skip thread 1)
        for tgt in resolved_targets:
            bot_chat_id = int(tgt["bot_chat_id"])
            tgt_ref = tgt["ref"]
            etopics = per_target_existing.get(bot_chat_id, {})
            if not etopics:
                continue
            for title, (thread_id, top_msg) in list(etopics.items()):
                if int(thread_id) == 1:
                    LOG.debug("Skipping existing target thread 1 for title=%s on %s", title, bot_chat_id)
                    continue
                if top_msg:
                    LOG.debug("Target %s topic '%s' already has top_msg=%s", bot_chat_id, title, top_msg)
                    continue
                # create placeholder in existing thread (use correct bot_chat_id and update per_target_existing)
                if bot:
                    try:
                        placeholder = await send_placeholder_with_retries(bot, bot_chat_id, int(thread_id), f"Migration Anchor - {title}")
                        # update the per-target map with found placeholder (may be None)
                        per_target_existing.setdefault(bot_chat_id, {})[title] = (int(thread_id), int(placeholder) if placeholder else None)
                        if placeholder:
                            LOG.info("Created placeholder in target %s for topic '%s': message_id=%s", bot_chat_id, title, placeholder)
                        else:
                            LOG.warning("Placeholder call returned no message_id for target %s topic '%s'", bot_chat_id, title)
                        # polite pause between placeholder creations
                        await asyncio.sleep(0.2)
                    except Exception as e:
                        LOG.warning("Could not create placeholder on target %s for topic '%s': %s", bot_chat_id, title, e)
                else:
                    LOG.warning("No bot configured; cannot post placeholder into existing topic '%s' on %s", title, bot_chat_id)

        state: Dict[str, Any] = {
            "generated_at": int(time.time()),
            "chat_ids": {"targets": [{"chat_id": int(t["bot_chat_id"]), "ref": t["ref"]} for t in resolved_targets], "sources": []},
            "mappings": {},
        }

        # iterate sources
        for src in SOURCE_GROUPS:
            try:
                src_ent = await client.get_entity(src)
                raw_src_id = int(getattr(src_ent, "id"))
                bot_src_id = int(f"-100{raw_src_id}")
                LOG.info("Resolved source: %s -> raw_id=%s bot_api_id=%s", src, raw_src_id, bot_src_id)
                state["chat_ids"]["sources"].append({"chat_id": int(bot_src_id), "ref": src})
            except Exception as e:
                LOG.warning("Failed to resolve source %s: %s", src, e)
                continue

            topics = await get_forum_topics_robust(client, src_ent)
            LOG.info("Found %s raw topics for source %s", len(topics), src)

            normalized: List[Dict[str, Any]] = []
            for t in topics:
                src_topic_id = _extract_topic_id(t)
                if not src_topic_id or src_topic_id == 0:
                    LOG.debug("Skipping invalid/zero topic id from topic object: %s", t)
                    continue
                if int(src_topic_id) == 1:
                    LOG.info("Skipping source topic 1 (unthreaded) for source %s", src)
                    continue
                title = None
                try:
                    title = getattr(t, "title", None) or getattr(t, "name", None)
                except Exception:
                    title = None
                title = str(title) if title is not None else f"topic-{src_topic_id}"
                top_msg = None
                for cand in ("top_message_id", "top_msg_id", "top_msg", "topic_message_id"):
                    if hasattr(t, cand):
                        top_msg = _safe_int(getattr(t, cand))
                        if top_msg:
                            break
                if top_msg is None and isinstance(t, dict):
                    for key in ("top_message_id", "top_msg_id", "top_msg", "topic_message_id"):
                        if key in t:
                            top_msg = _safe_int(t.get(key))
                            if top_msg:
                                break
                normalized.append({"topic_id": int(src_topic_id), "title": title, "top_msg": top_msg})

            LOG.info("Normalized %s topics for source %s", len(normalized), src)

            # for each normalized topic: build mapping and ensure placeholders on ALL targets
            target_bot_ids = [int(t["bot_chat_id"]) for t in resolved_targets]
            for nt in normalized:
                source_topic_id = int(nt["topic_id"])
                source_top_message_id = int(nt["top_msg"]) if nt.get("top_msg") else None
                source_title = nt.get("title") or f"topic-{source_topic_id}"

                # try to discover source_thread_id (best-effort)
                discovered_thread = None
                try:
                    discovered_thread = await discover_source_thread_id(client, raw_src_id, source_topic_id, source_top_message_id)
                    if discovered_thread:
                        LOG.info("Discovered source thread id=%s for source %s topic %s", discovered_thread, raw_src_id, source_topic_id)
                except Exception as e:
                    LOG.debug("discover_source_thread_id raised: %s", e)

                # placeholders per target
                placeholders: Dict[str, Optional[int]] = {}
                for tgt in resolved_targets:
                    tgt_id = int(tgt["bot_chat_id"])
                    tgt_ref = tgt["ref"]
                    # check if topic exists with same title on this target
                    existing = per_target_existing.get(tgt_id, {})
                    found = existing.get(source_title)
                    if found:
                        existing_thread_id, existing_top_msg = found
                        # thread 1: skip (unthreaded bucket)
                        if int(existing_thread_id) == 1:
                            placeholders[str(tgt_id)] = None
                        elif existing_top_msg:
                            placeholders[str(tgt_id)] = int(existing_top_msg)
                        else:
                            # no top_msg recorded -> send placeholder into this existing thread
                            ph = None
                            if bot:
                                try:
                                    ph = await send_placeholder_with_retries(bot, tgt_id, int(existing_thread_id), f"Migration Anchor - {source_title}")
                                    # update per_target_existing for future runs
                                    per_target_existing.setdefault(tgt_id, {})[source_title] = (int(existing_thread_id), int(ph) if ph else None)
                                    if ph:
                                        LOG.info("Created placeholder in target %s for existing thread %s -> msg=%s", tgt_id, existing_thread_id, ph)
                                except Exception as e:
                                    LOG.warning("Failed to create placeholder on target %s for existing thread %s: %s", tgt_id, existing_thread_id, e)
                            placeholders[str(tgt_id)] = int(ph) if ph else None
                    else:
                        # topic does not exist on this target -> try create topic + placeholder
                        ph = None
                        try:
                            ph = await ensure_placeholder_for_target_topic(bot=bot, client=client, target_bot_chat_id=tgt_id, desired_topic_id=source_topic_id, source_title=source_title)
                            if ph:
                                LOG.info("Created placeholder on target %s for new topic '%s' -> msg=%s", tgt_id, source_title, ph)
                        except Exception as e:
                            LOG.warning("Error ensuring placeholder on target %s for source_topic %s: %s", tgt_id, source_topic_id, e)
                        placeholders[str(tgt_id)] = int(ph) if ph else None

                # deterministic assignment of one target for the topic (stable hash)
                assigned_target = choose_target_for_topic(source_topic_id, target_bot_ids)

                # DO NOT backfill source_top_message_id from target placeholders.
                # source_top_message_id must be an ID in the source chat (if known from topic info or discovery).

                # write mapping
                state["mappings"][str(source_topic_id)] = {
                    "source_topic_id": int(source_topic_id),
                    "source_title": source_title,
                    "source_top_message_id": int(source_top_message_id) if source_top_message_id else None,
                    # keep numeric target_topic_id for compatibility: choose assigned target's numeric id (use same id as source by default)
                    "target_topic_id": int(source_topic_id),
                    "placeholders": placeholders,
                    "assigned_target": int(assigned_target),
                    "placeholder_msg_id": int(placeholders.get(str(assigned_target))) if placeholders.get(str(assigned_target)) else None,
                    "target_top_message": int(placeholders.get(str(assigned_target))) if placeholders.get(str(assigned_target)) else None,
                    "source_chat_id": bot_src_id,
                    "source_thread_id_discovered": int(discovered_thread) if discovered_thread else None,
                }

                LOG.info("Mapping created: src_topic=%s title=%s -> assigned_target=%s placeholders=%s", source_topic_id, source_title, assigned_target, {k: v for k, v in placeholders.items() if v})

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
