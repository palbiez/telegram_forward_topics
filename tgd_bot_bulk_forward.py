#!/usr/bin/env python3
# tgd_bot_bulk_forward.py (adapted to tgd_build_state output and multi-target distribution)
"""
Bulk forward messages from source forum topics into target group topics.
- Compatible with tgd_build_state.py state.json structure (multi-targets, placeholders).
- Uses Telethon for enumeration and aiogram Bot API for forwarding (bulk forward when possible).
- Distributes topics across targets to approximate equal total message counts while keeping topics intact.
- Respects FORWARD_BATCH_SIZE from tgd_config and RATE_LIMIT_DELAY / FLOODWAIT_BUFFER.
- Writes checkpoints per-source/topic and persists forwarded set.

Notes:
- This file intentionally does not recreate state.json; it reads the structure produced by tgd_build_state.py.
- See project conventions: filenames prefixed with tgd_, Telethon 1.42 assumptions apply.
"""

from __future__ import annotations

import asyncio
import json
import logging
import random
import time
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple

from telethon import TelegramClient
from telethon.errors import FloodWaitError

from aiogram import Bot
from aiogram.exceptions import TelegramBadRequest, TelegramNetworkError, TelegramRetryAfter

import tgd_config as cfg

# adopt config names and defaults
api_id = getattr(cfg, "api_id", None)
api_hash = getattr(cfg, "api_hash", None)
session = getattr(cfg, "session", "user_session")
bot_token = getattr(cfg, "bot_token", None)
STATE_FILE = getattr(cfg, "STATE_FILE", getattr(cfg, "state_file", "state.json"))
PERSIST_FORWARDED_UIDS_FILE = getattr(cfg, "PERSIST_FORWARDED_UIDS_FILE", "forwarded_uids.json")
RATE_LIMIT_DELAY = getattr(cfg, "RATE_LIMIT_DELAY", 0.5)
CONCURRENCY = getattr(cfg, "CONCURRENCY", 5)
FLOODWAIT_BUFFER = getattr(cfg, "FLOODWAIT_BUFFER", 5)
CHECKPOINT_DIR = getattr(cfg, "CHECKPOINT_DIR", "checkpoints")
SNAPSHOT_INTERVAL_MESSAGES = getattr(cfg, "SNAPSHOT_INTERVAL_MESSAGES", 200)
LOG_DIR = getattr(cfg, "LOG_DIR", "logs")
LOG_LEVEL = getattr(cfg, "LOG_LEVEL", "INFO")
FORWARD_BATCH_SIZE = getattr(cfg, "FORWARD_BATCH_SIZE", 50)

LOG_PATH = Path(LOG_DIR) / "tgd_bot_bulk_forward.log"
LOG_PATH.parent.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=getattr(logging, str(LOG_LEVEL).upper(), logging.INFO),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    handlers=[
        logging.FileHandler(LOG_PATH, encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
LOG = logging.getLogger("tgd_bot_bulk_forward")

STATE_PATH = Path(STATE_FILE or "state.json")
FORWARDED_PATH = Path(PERSIST_FORWARDED_UIDS_FILE or "forwarded_uids.json")
CHECKPOINT_PATH = Path(CHECKPOINT_DIR or "checkpoints")
CHECKPOINT_PATH.mkdir(parents=True, exist_ok=True)

MSG_CACHE_DB = Path("message_cache.db")


# ----------------- state helpers -----------------
def load_state() -> dict:
    if not STATE_PATH.exists():
        raise SystemExit(f"state.json not found: {STATE_PATH}. Run tgd_build_state.py first.")
    return json.loads(STATE_PATH.read_text(encoding="utf-8"))


def load_forwarded() -> Set[str]:
    if not FORWARDED_PATH.exists():
        return set()
    data = json.loads(FORWARDED_PATH.read_text(encoding="utf-8"))
    return set(data.keys())


def save_forwarded(forwarded: Set[str]) -> None:
    tmp = FORWARDED_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps({k: True for k in sorted(forwarded)}, indent=2), encoding="utf-8")
    tmp.replace(FORWARDED_PATH)


def cp_file_for(src_chat_id: int, src_topic_id: int) -> Path:
    return CHECKPOINT_PATH / f"cp_{src_chat_id}_{src_topic_id}.json"


def load_checkpoint(src_chat_id: int, src_topic_id: int) -> Dict:
    p = cp_file_for(src_chat_id, src_topic_id)
    if not p.exists():
        return {"last_src_msg_id": 0, "forwarded_count": 0, "updated_at": None}
    return json.loads(p.read_text(encoding="utf-8"))


def save_checkpoint(src_chat_id: int, src_topic_id: int, last_src_msg_id: int, forwarded_count: int) -> None:
    p = cp_file_for(src_chat_id, src_topic_id)
    p.write_text(
        json.dumps(
            {
                "last_src_msg_id": int(last_src_msg_id),
                "forwarded_count": int(forwarded_count),
                "updated_at": int(time.time()),
            },
            indent=2,
        ),
        encoding="utf-8",
    )


# ----------------- message cache -----------------
def init_msg_cache(db_path: Path = MSG_CACHE_DB) -> None:
    conn = sqlite3.connect(str(db_path))
    with closing(conn):
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS messages (
                chat_id INTEGER,
                msg_id INTEGER PRIMARY KEY,
                message_thread_id INTEGER,
                reply_to_top_id INTEGER,
                date_ts INTEGER
            )
            """
        )
        cur.execute("CREATE INDEX IF NOT EXISTS idx_chat_thread ON messages(chat_id, message_thread_id)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_chat_reply ON messages(chat_id, reply_to_top_id)")
        conn.commit()


async def build_message_cache(client: TelegramClient, src_chat_id: int, db_path: Path = MSG_CACHE_DB, force: bool = False):
    init_msg_cache(db_path)
    conn = sqlite3.connect(str(db_path))
    cur = conn.cursor()

    cur.execute("SELECT COUNT(1) FROM messages WHERE chat_id = ?", (src_chat_id,))
    row = cur.fetchone()
    if row and row[0] > 0 and not force:
        LOG.info("Message cache already exists for chat %s (rows=%s); skipping rebuild", src_chat_id, row[0])
        conn.close()
        return

    LOG.info("Building message cache for chat %s — this may take time.", src_chat_id)
    batch = []
    inserted = 0
    scanned = 0
    LOG_EVERY = 2000
    MAX_SCAN = 500000

    async for msg in client.iter_messages(entity=src_chat_id, reverse=True):
        scanned += 1
        if scanned % LOG_EVERY == 0:
            LOG.info("Cache progress: chat=%s scanned=%s inserted=%s last_msg_id=%s", src_chat_id, scanned, inserted, getattr(msg, "id", None))
        if scanned >= MAX_SCAN:
            LOG.warning("Reached MAX_SCAN=%s while building cache for %s — stopping", MAX_SCAN, src_chat_id)
            break

        msg_id = int(getattr(msg, "id", 0))
        if not msg_id:
            continue

        thread = getattr(msg, "message_thread_id", None)
        reply_to_top = None
        rt = getattr(msg, "reply_to", None)
        if rt:
            reply_to_top = getattr(rt, "reply_to_top_id", None) or getattr(rt, "reply_to_msg_id", None) or None

        ts = None
        if getattr(msg, "date", None):
            try:
                ts = int(getattr(msg, "date").timestamp())
            except Exception:
                ts = None

        batch.append((src_chat_id, msg_id, thread if thread is not None else None, reply_to_top if reply_to_top is not None else None, ts if ts else None))
        if len(batch) >= 500:
            cur.executemany("INSERT OR IGNORE INTO messages (chat_id, msg_id, message_thread_id, reply_to_top_id, date_ts) VALUES (?, ?, ?, ?, ?)", batch)
            conn.commit()
            inserted += len(batch)
            batch = []

    if batch:
        cur.executemany("INSERT OR IGNORE INTO messages (chat_id, msg_id, message_thread_id, reply_to_top_id, date_ts) VALUES (?, ?, ?, ?, ?)", batch)
        conn.commit()
        inserted += len(batch)

    conn.close()
    LOG.info("Finished building message cache for chat %s: scanned=%s inserted=%s", src_chat_id, scanned, inserted)


def query_cache_for_topic(db_path: Path, src_chat_id: int, topic_ids: List[int], top_message_candidates: List[int]) -> List[int]:
    conn = sqlite3.connect(str(db_path))
    cur = conn.cursor()

    where_clauses = []
    params: List[int] = []

    if topic_ids:
        placeholders = ",".join("?" for _ in topic_ids)
        where_clauses.append(f"message_thread_id IN ({placeholders})")
        params.extend(topic_ids)

    if top_message_candidates:
        placeholders = ",".join("?" for _ in top_message_candidates)
        where_clauses.append(f"reply_to_top_id IN ({placeholders})")
        params.extend(top_message_candidates)

    if not where_clauses:
        conn.close()
        return []

    where = " OR ".join(where_clauses)
    sql = f"SELECT msg_id, message_thread_id, reply_to_top_id FROM messages WHERE chat_id = ? AND ({where}) ORDER BY msg_id ASC"
    params = [src_chat_id] + params
    cur.execute(sql, params)
    rows = cur.fetchall()
    if rows:
        conn.close()
        return [int(r[0]) for r in rows]

    # --- Heuristischer Fallback: falls keine Treffer, versuche alternative Suche ---
    # 1) Wenn top_message_candidates gegeben sind: suche alle Nachrichten, die reply_to_top_id == top_msg
    if top_message_candidates:
        placeholders = ",".join("?" for _ in top_message_candidates)
        sql2 = f"SELECT msg_id FROM messages WHERE chat_id = ? AND reply_to_top_id IN ({placeholders}) ORDER BY msg_id ASC"
        params2 = [src_chat_id] + top_message_candidates
        cur.execute(sql2, params2)
        rows2 = cur.fetchall()
        if rows2:
            conn.close()
            return [int(r[0]) for r in rows2]

    # 2) Falls das Topic tatsächlich message_thread_id benutzt, aber nicht gesetzt wurde:
    #    Versuche Grobsuche: Nachrichten in einem Bereich um den top_message (±2000)
    if top_message_candidates:
        mids = []
        for top in top_message_candidates:
            if top:
                lo = max(1, int(top) - 2000)
                hi = int(top) + 2000
                cur.execute("SELECT msg_id FROM messages WHERE chat_id = ? AND msg_id BETWEEN ? AND ? ORDER BY msg_id ASC", (src_chat_id, lo, hi))
                rows3 = cur.fetchall()
                for r in rows3:
                    mids.append(int(r[0]))
        if mids:
            conn.close()
            return sorted(set(mids))

    conn.close()
    return []


# ----------------- forwarding primitives -----------------
async def forward_bulk(bot, chat_id, from_chat_id, message_ids: list, message_thread_id: Optional[int]=None):
    """Chunk and forward via bot.forward_messages when available. Falls back to per-message forward on error."""
    CHUNK = min(100, int(FORWARD_BATCH_SIZE or 50))
    for i in range(0, len(message_ids), CHUNK):
        chunk = message_ids[i:i+CHUNK]
        try:
            # aiogram Bot.forward_messages signature: forward_messages(chat_id, from_chat_id, message_ids, message_thread_id=...)
            await bot.forward_messages(chat_id=int(chat_id), from_chat_id=int(from_chat_id), message_ids=chunk, message_thread_id=message_thread_id)
        except TelegramBadRequest as e:
            LOG.warning("Bulk forward failed for chunk starting %s: %s", chunk[0], e)
            for mid in chunk:
                try:
                    await bot.forward_message(chat_id=int(chat_id), from_chat_id=int(from_chat_id), message_id=mid, message_thread_id=message_thread_id)
                except Exception as e2:
                    LOG.warning("Single forward failed for %s: %s", mid, e2)
        except TelegramRetryAfter as e:
            sleep_s = int(getattr(e, "retry_after", 5)) + int(FLOODWAIT_BUFFER)
            LOG.warning("Bulk forward rate-limited: sleeping %ss", sleep_s)
            await asyncio.sleep(sleep_s)
            # retry this chunk once more after sleep
            try:
                await bot.forward_messages(chat_id=int(chat_id), from_chat_id=int(from_chat_id), message_ids=chunk, message_thread_id=message_thread_id)
            except Exception as e2:
                LOG.warning("Retry bulk-forward failed: %s", e2)
        except Exception as e:
            LOG.exception("Unexpected error in forward_bulk: %s", e)


async def bot_forward_with_retry(
    bot: Bot,
    target_chat_id: int,
    source_chat_id: int,
    message_id: int,
    target_thread_id: Optional[int],
    max_attempts: int = 3,
) -> None:
    base_sleep = 1.0
    for attempt in range(1, max_attempts + 1):
        try:
            kwargs = {}
            if target_thread_id:
                kwargs["message_thread_id"] = int(target_thread_id)
            await bot.forward_message(chat_id=int(target_chat_id), from_chat_id=int(source_chat_id), message_id=int(message_id), **kwargs)
            return
        except TelegramRetryAfter as e:
            sleep_s = int(getattr(e, "retry_after", 5)) + int(FLOODWAIT_BUFFER)
            LOG.warning("Bot API rate-limited (retry_after=%s). Sleeping %ss", getattr(e, "retry_after", None), sleep_s)
            await asyncio.sleep(sleep_s)
            continue
        except TelegramNetworkError as e:
            sleep_s = min(60.0, base_sleep * (2 ** (attempt - 1))) + random.random()
            LOG.warning("Network error attempt %s/%s: %s. Sleeping %.1fs", attempt, max_attempts, e, sleep_s)
            await asyncio.sleep(sleep_s)
            continue
        except TelegramBadRequest as e:
            msg = str(e)
            LOG.debug("TelegramBadRequest on forward attempt %s/%s: %s", attempt, max_attempts, msg)
            # try fallback raw id
            if "message to forward not found" in msg.lower() or "message can't be forwarded" in msg.lower():
                raw_candidate = None
                try:
                    if str(source_chat_id).startswith("-100"):
                        raw_candidate = int(str(source_chat_id).lstrip("-100"))
                    else:
                        raw_candidate = int(str(source_chat_id).lstrip("-"))
                except Exception:
                    raw_candidate = None

                if raw_candidate:
                    try:
                        kwargs = {}
                        if target_thread_id:
                            kwargs["message_thread_id"] = int(target_thread_id)
                        await bot.forward_message(chat_id=int(target_chat_id), from_chat_id=int(raw_candidate), message_id=int(message_id), **kwargs)
                        LOG.info("Fallback forward succeeded using raw source id=%s message=%s", raw_candidate, message_id)
                        return
                    except Exception as e2:
                        LOG.debug("Fallback forward using raw source id failed: %s", e2)
            raise
        except Exception as e:
            sleep_s = min(60.0, base_sleep * (2 ** (attempt - 1))) + random.random()
            LOG.warning("Unexpected error attempt %s/%s: %s. Sleeping %.1fs", attempt, max_attempts, e, sleep_s)
            await asyncio.sleep(sleep_s)
            continue
    raise RuntimeError(f"Forward failed after {max_attempts} attempts: {source_chat_id}:{message_id}")


# ----------------- iteration helpers -----------------
async def iterate_topic_message_ids(
    client: TelegramClient, src_chat_id: int, src_topic_id: Optional[int], src_top_msg_id: Optional[int] = None
):
    if src_topic_id is not None:
        try:
            async for msg in client.iter_messages(entity=src_chat_id, message_thread_id=src_topic_id, reverse=True):
                if getattr(msg, "id", None):
                    yield int(msg.id)
            return
        except TypeError:
            LOG.info("iter_messages() does not accept message_thread_id; using cache fallback")
        except Exception as e:
            LOG.warning("iter_messages(message_thread_id=...) failed (%s); falling back to cache", e)

    # fallback
    init_msg_cache()
    await build_message_cache(client, src_chat_id)

    topic_ids = [int(src_topic_id)] if src_topic_id is not None else []
    top_candidates = [int(src_top_msg_id)] if src_top_msg_id else []

    msg_ids = query_cache_for_topic(MSG_CACHE_DB, src_chat_id, topic_ids, top_candidates)
    LOG.info("Cache query: chat=%s topic=%s -> %s messages (topic_ids=%s top_candidates=%s)", src_chat_id, src_topic_id, len(msg_ids), topic_ids, top_candidates)

    # anchor heuristics (same as build_state helper behavior) omitted for brevity
    for mid in msg_ids:
        yield int(mid)


# ----------------- topic-level forward -----------------
async def forward_topic(
    client: TelegramClient,
    bot: Bot,
    target_chat_id: int,
    src_chat_id: int,
    src_topic_id: int,
    target_topic_id: Optional[int],
    forwarded: Set[str],
    src_top_message_id: Optional[int] = None,
) -> Tuple[int, int]:
    cp = load_checkpoint(src_chat_id, src_topic_id)
    last_done = int(cp.get("last_src_msg_id", 0))
    forwarded_count = int(cp.get("forwarded_count", 0))

    LOG.info("Start topic: src_chat=%s src_topic=%s -> target_chat=%s thread=%s (checkpoint last=%s, count=%s)", src_chat_id, src_topic_id, target_chat_id, target_topic_id, last_done, forwarded_count)

    target_thread_arg = int(target_topic_id) if (target_topic_id and int(target_topic_id) != 1) else None

    newest_id = last_done
    processed_since_snapshot = 0

    batch: List[int] = []
    batch_keys: List[str] = []

    async def flush_batch():
        nonlocal batch, batch_keys, forwarded_count, newest_id, processed_since_snapshot
        if not batch:
            return
        try:
            await forward_bulk(bot, int(target_chat_id), int(src_chat_id), batch, message_thread_id=target_thread_arg)
            for k in batch_keys:
                forwarded.add(k)
            forwarded_count += len(batch)
            newest_id = max(newest_id, max(batch))
            processed_since_snapshot += len(batch)
            LOG.info("Bulk-forwarded %s messages to %s (thread=%s)", len(batch), target_chat_id, target_thread_arg)
        except TelegramRetryAfter as e:
            sleep_s = int(getattr(e, "retry_after", 5)) + int(FLOODWAIT_BUFFER)
            LOG.warning("Bot API rate-limited during bulk-forward: sleeping %ss", sleep_s)
            await asyncio.sleep(sleep_s)
        except TelegramBadRequest as e:
            msg = str(e).lower()
            LOG.warning("Bulk-forward TelegramBadRequest: %s", e)
            if "channel_private" in msg or "chat not found" in msg or "bot was blocked" in msg:
                LOG.error("Target chat appears gone/private/blocked: %s. Aborting pending forwards for this topic.", target_chat_id)
                raise
            LOG.info("Falling back to single-message forwards for this chunk")
            for mid in batch:
                key = f"{src_chat_id}:{mid}"
                if key in forwarded:
                    continue
                try:
                    await bot_forward_with_retry(bot=bot, target_chat_id=target_chat_id, source_chat_id=src_chat_id, message_id=mid, target_thread_id=target_thread_arg)
                    forwarded.add(key)
                    forwarded_count += 1
                    if mid > newest_id:
                        newest_id = mid
                    processed_since_snapshot += 1
                except Exception as e2:
                    LOG.warning("Single forward fallback failed for %s: %s", mid, e2)
        except Exception as e:
            LOG.exception("Unexpected exception while bulk-forwarding chunk: %s", e)
            for mid in batch:
                key = f"{src_chat_id}:{mid}"
                if key in forwarded:
                    continue
                try:
                    await bot_forward_with_retry(bot=bot, target_chat_id=target_chat_id, source_chat_id=src_chat_id, message_id=mid, target_thread_id=target_thread_arg)
                    forwarded.add(key)
                    forwarded_count += 1
                    if mid > newest_id:
                        newest_id = mid
                    processed_since_snapshot += 1
                except Exception as e2:
                    LOG.warning("Single forward fallback failed for %s: %s", mid, e2)

        if processed_since_snapshot >= int(SNAPSHOT_INTERVAL_MESSAGES):
            save_forwarded(forwarded)
            save_checkpoint(src_chat_id, src_topic_id, newest_id, forwarded_count)
            LOG.info("Snapshot: src_chat=%s src_topic=%s last=%s forwarded_count=%s", src_chat_id, src_topic_id, newest_id, forwarded_count)
            processed_since_snapshot = 0

        batch = []
        batch_keys = []

    # iterate messages oldest->newest
    async for mid in iterate_topic_message_ids(client, src_chat_id, src_topic_id, src_top_message_id):
        if not mid:
            continue
        mid = int(mid)
        if mid <= last_done:
            continue
        key = f"{src_chat_id}:{mid}"
        if key in forwarded:
            continue
        batch.append(mid)
        batch_keys.append(key)
        if len(batch) >= int(FORWARD_BATCH_SIZE or 50):
            await asyncio.sleep(float(RATE_LIMIT_DELAY))
            try:
                await flush_batch()
            except Exception as e:
                LOG.exception("Critical error during flush_batch: %s", e)
                raise

    if batch:
        await asyncio.sleep(float(RATE_LIMIT_DELAY))
        await flush_batch()

    save_forwarded(forwarded)
    save_checkpoint(src_chat_id, src_topic_id, newest_id, forwarded_count)

    LOG.info("Finished topic: src_chat=%s src_topic=%s last=%s forwarded_count=%s", src_chat_id, src_topic_id, newest_id, forwarded_count)
    return forwarded_count, newest_id


# ----------------- distribution logic -----------------
async def estimate_topic_size(client: TelegramClient, src_chat_id: int, src_topic_id: int, src_top_msg_id: Optional[int]) -> int:
    """Estimate number of messages in a topic using server-side iter_messages when possible; fallback to cache query count."""
    count = 0
    try:
        async for _ in client.iter_messages(entity=src_chat_id, message_thread_id=src_topic_id, reverse=True):
            count += 1
            if count > 2000 and count % 500 == 0:
                # early exit for very large topics; we'll use rough sizes
                break
        # if nothing found but iter_messages returned zero, fall through to cache path
        if count > 0:
            return count
    except Exception:
        # fallback to cache
        pass

    init_msg_cache()
    await build_message_cache(client, src_chat_id)
    msg_ids = query_cache_for_topic(MSG_CACHE_DB, src_chat_id, [int(src_topic_id)] if src_topic_id else [], [int(src_top_msg_id)] if src_top_msg_id else [])
    size = len(msg_ids)
    if size == 0:
        # If no data, assume minimal size 1 so balancing doesn't dump everything into one target
        return 1
    return size


def balance_topics_among_targets(topic_sizes: List[Tuple[int, int]], target_ids: List[int]) -> Dict[int, List[int]]:
    """Greedy bin-packing: assigns topics (topic_id,size) to targets to balance total sizes.
    Returns mapping target_id -> list of topic_ids.
    """
    if not topic_sizes:
        return {tid: [] for tid in target_ids}

    # if all sizes are 1 or very small, distribute round-robin to avoid skew
    sizes = [s for _, s in topic_sizes]
    if max(sizes) <= 1:
        result = {tid: [] for tid in target_ids}
        i = 0
        for topic_id, _ in topic_sizes:
            result[target_ids[i % len(target_ids)]].append(int(topic_id))
            i += 1
        return result

    # initialize bins
    bins = {tid: {"size": 0, "topics": []} for tid in target_ids}
    # sort topics descending by size
    sorted_topics = sorted(topic_sizes, key=lambda t: t[1], reverse=True)
    for topic_id, size in sorted_topics:
        # pick target with smallest current size
        target = min(bins.items(), key=lambda kv: kv[1]["size"])[0]
        bins[target]["topics"].append(int(topic_id))
        bins[target]["size"] += int(size)
    return {tid: bins[tid]["topics"] for tid in bins}


# ----------------- main -----------------
async def main():
    LOG.info("Starting tgd_bot_bulk_forward (multi-target aware)")
    state = load_state()

    # resolve targets from state.json format: state["chat_ids"]["targets"] -> list of {chat_id, ref}
    targets_list = state.get("chat_ids", {}).get("targets", [])
    if not targets_list:
        LOG.error("No targets in state.json; aborting")
        return
    target_chat_ids = [int(t["chat_id"]) for t in targets_list]

    # single source support for now: first source in state
    sources = state.get("chat_ids", {}).get("sources", [])
    if not sources:
        LOG.error("No sources in state.json; aborting")
        return

    mappings: Dict[str, Dict] = state.get("mappings", {}) or {}

    forwarded = load_forwarded()
    LOG.info("Loaded forwarded set: %s entries", len(forwarded))

    client = TelegramClient(session or "tgd_user_session", api_id, api_hash)
    bot = Bot(token=bot_token) if bot_token else None

    await client.start()
    LOG.info("Telethon client started")

    try:
        # estimate sizes per topic (may be slow); collect topics from mappings
        topic_list = []  # list of (topic_id, src_chat_id, src_top_msg)
        for k, m in mappings.items():
            tid = int(m.get("source_topic_id"))
            src_chat_id = int(m.get("source_chat_id"))
            # prefer explicit source_top_message_id; fall back to placeholder_msg_id or target_top_message
            top_msg = m.get("source_top_message_id")
            if not top_msg:
                # placeholder_msg_id may be integer or string; try both
                top_msg = m.get("placeholder_msg_id") or m.get("target_top_message")
            try:
                top_msg = int(top_msg) if top_msg is not None else None
            except Exception:
                top_msg = None
            topic_list.append((tid, src_chat_id, top_msg))

        topic_sizes = []
        for tid, src_chat_id, top_msg in topic_list:
            LOG.info("Estimating size for topic %s in chat %s", tid, src_chat_id)
            size = await estimate_topic_size(client, src_chat_id, tid, top_msg)
            LOG.info("Estimated topic %s -> ~%s messages", tid, size)
            topic_sizes.append((tid, size))

        # balance topics across configured targets
        assignment = balance_topics_among_targets(topic_sizes, target_chat_ids)
        LOG.info("Balanced assignment: %s", {k: len(v) for k, v in assignment.items()})

        # create reverse mapping: topic_id -> assigned target
        topic_to_target: Dict[int, int] = {}
        for tgt, tlist in assignment.items():
            for t in tlist:
                topic_to_target[int(t)] = int(tgt)

        # now process topics grouped by assigned target but interleave to avoid hammering single target
        # We'll create an ordered list of (target, topic_id, mapping)
        work_queue: List[Tuple[int, int, Dict]] = []
        for k, m in mappings.items():
            tid = int(m.get("source_topic_id"))
            assigned = topic_to_target.get(tid, int(m.get("assigned_target", target_chat_ids[0])))
            work_queue.append((int(assigned), tid, m))

        # group by target and then iterate round-robin across groups so we fill one topic into each target in turns
        grouped: Dict[int, List[Tuple[int, Dict]]] = {}
        for tgt, tid, m in work_queue:
            grouped.setdefault(tgt, []).append((tid, m))

        # prepare round-robin ordering
        max_len = max(len(v) for v in grouped.values())
        rr_order: List[Tuple[int, int, Dict]] = []
        for i in range(max_len):
            for tgt in target_chat_ids:
                lst = grouped.get(tgt, [])
                if i < len(lst):
                    tid, m = lst[i]
                    rr_order.append((tgt, tid, m))

        # process in rr_order
        for tgt_chat_id, src_topic_id, mapping in rr_order:
            src_chat_id = int(mapping.get("source_chat_id"))
            # derive top_msg for iterate_topic_message_ids
            top_msg = mapping.get("source_top_message_id")
            if not top_msg:
                top_msg = mapping.get("placeholder_msg_id") or mapping.get("target_top_message")
            try:
                top_msg = int(top_msg) if top_msg is not None else None
            except Exception:
                top_msg = None

            # determine target_topic id from placeholders for this target if present
            placeholders = mapping.get("placeholders", {}) or {}
            placeholder_for_target = placeholders.get(str(tgt_chat_id)) or None
            # target_topic_id should remain the same as source_topic_id to preserve thread ids
            effective_thread = int(mapping.get("target_topic_id", src_topic_id))

            LOG.info("Forwarding topic %s -> target %s thread %s", src_topic_id, tgt_chat_id, effective_thread)

            try:
                await forward_topic(
                    client=client,
                    bot=bot,
                    target_chat_id=int(tgt_chat_id),
                    src_chat_id=src_chat_id,
                    src_topic_id=int(src_topic_id),
                    target_topic_id=effective_thread,
                    forwarded=forwarded,
                    src_top_message_id=top_msg,
                )
            except FloodWaitError as e:
                sleep_s = int(getattr(e, "seconds", 0)) + int(FLOODWAIT_BUFFER)
                LOG.warning("Telethon FloodWait: sleeping %ss", sleep_s)
                await asyncio.sleep(sleep_s)
                # retry this topic once
                await forward_topic(
                    client=client,
                    bot=bot,
                    target_chat_id=int(tgt_chat_id),
                    src_chat_id=src_chat_id,
                    src_topic_id=int(src_topic_id),
                    target_topic_id=effective_thread,
                    forwarded=forwarded,
                    src_top_message_id=top_msg,
                )
            except TelegramBadRequest as e:
                LOG.error("BadRequest forwarding topic %s -> %s: %s", src_topic_id, tgt_chat_id, e)
                # if target appears removed, continue to next
                continue

            # safe pause between finishing one topic and starting another to avoid mass deletions
            await asyncio.sleep(float(RATE_LIMIT_DELAY) * 2)

    finally:
        save_forwarded(forwarded)
        try:
            await client.disconnect()
        except Exception:
            pass
        if bot:
            try:
                await bot.session.close()
            except Exception:
                pass
        LOG.info("Done. Persisted %s forwarded_uids to %s", len(forwarded), FORWARDED_PATH)


if __name__ == "__main__":
    asyncio.run(main())
