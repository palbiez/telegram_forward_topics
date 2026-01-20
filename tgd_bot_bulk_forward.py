#!/usr/bin/env python3
# tgd_bot_bulk_forward.py
"""
Bulk forward messages from source forum topics into a target group topics.
- Uses Telethon (user) for message enumeration (fast path where possible).
- Falls back to local sqlite cache (message_cache.db) which stores
  (chat_id, msg_id, message_thread_id, reply_to_top_id, date_ts).
- Forwards via Bot API (aiogram) using real forward_message calls (no download/upload).
- Respects LOG_LEVEL in tgd_config for debug output.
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

from tgd_config import (
    api_id,
    api_hash,
    session,
    bot_token,
    STATE_FILE,
    PERSIST_FORWARDED_UIDS_FILE,
    RATE_LIMIT_DELAY,
    CONCURRENCY,
    FLOODWAIT_BUFFER,
    CHECKPOINT_DIR,
    SNAPSHOT_INTERVAL_MESSAGES,
    LOG_DIR,
    LOG_LEVEL,
)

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
    """
    Scans the chat once and stores (msg_id, message_thread_id, reply_to_top_id, date_ts) in sqlite.
    FloodWait-aware; logs progress.
    """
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
        # attempt to get reply_to_top_id from message's reply_to object or attributes
        reply_to_top = None
        rt = getattr(msg, "reply_to", None)
        if rt:
            # Telethon reply objects vary — try common fields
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
    """
    Query sqlite cache for msg_ids matching message_thread_id IN topic_ids OR reply_to_top_id IN top_message_candidates.
    Returns list of msg_ids sorted ascending (oldest -> newest).
    """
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
        return []

    where = " OR ".join(where_clauses)
    sql = f"SELECT msg_id FROM messages WHERE chat_id = ? AND ({where}) ORDER BY msg_id ASC"
    params = [src_chat_id] + params
    cur.execute(sql, params)
    rows = cur.fetchall()
    conn.close()
    return [int(r[0]) for r in rows]


async def iterate_topic_messages(
    client: TelegramClient, src_chat_id: int, src_topic_id: Optional[int], src_top_msg_id: Optional[int] = None
):
    """
    Yields message ids for the topic:
      - Fast path: server-side filtered iter_messages with message_thread_id
      - Fallback: build local cache and query via query_cache_for_topic
    """
    if src_topic_id is not None:
        try:
            async for msg in client.iter_messages(entity=src_chat_id, message_thread_id=src_topic_id, reverse=True):
                if getattr(msg, "id", None):
                    yield int(msg.id)
            return
        except TypeError:
            LOG.info("iter_messages() unterstützt message_thread_id nicht; nutze lokale Filterung (src_chat_id=%s, src_topic_id=%s).", src_chat_id, src_topic_id)
        except Exception as e:
            LOG.warning("iter_messages(message_thread_id=...) failed (%s); falling back to cache", e)

    # fallback: ensure cache exists then query
    init_msg_cache()
    await build_message_cache(client, src_chat_id)

    topic_ids = []
    if src_topic_id is not None:
        topic_ids.append(int(src_topic_id))

    top_candidates = []
    if src_top_msg_id:
        top_candidates.append(int(src_top_msg_id))

    msg_ids = query_cache_for_topic(MSG_CACHE_DB, src_chat_id, topic_ids, top_candidates)
    LOG.info("Cache query: chat=%s topic=%s -> %s messages", src_chat_id, src_topic_id, len(msg_ids))
    for mid in msg_ids:
        yield int(mid)


async def bot_forward_with_retry(
    bot: Bot,
    target_chat_id: int,
    source_chat_id: int,
    message_id: int,
    target_thread_id: Optional[int],
    max_attempts: int = 8,
) -> None:
    """
    Forward a single message via Bot API with robust retry/backoff.
    """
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
            LOG.warning("Bot API rate-limited (retry_after=%s). Sleeping %ss", sleep_s, sleep_s)
            await asyncio.sleep(sleep_s)
        except TelegramNetworkError as e:
            sleep_s = min(60.0, base_sleep * (2 ** (attempt - 1))) + random.random()
            LOG.warning("Network error attempt %s/%s: %s. Sleeping %.1fs", attempt, max_attempts, e, sleep_s)
            await asyncio.sleep(sleep_s)
        except TelegramBadRequest as e:
            LOG.error("TelegramBadRequest forwarding %s:%s -> %s (attempt %s): %s", source_chat_id, message_id, target_chat_id, attempt, e)
            # unrecoverable for this message in many cases -> re-raise
            raise
        except Exception as e:
            sleep_s = min(60.0, base_sleep * (2 ** (attempt - 1))) + random.random()
            LOG.warning("Unexpected error attempt %s/%s: %s. Sleeping %.1fs", attempt, max_attempts, e, sleep_s)
            await asyncio.sleep(sleep_s)

    raise RuntimeError(f"Forward failed after {max_attempts} attempts: {source_chat_id}:{message_id}")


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
    """
    Forward all messages from one source topic. Returns (forwarded_count, last_src_msg_id).
    """
    cp = load_checkpoint(src_chat_id, src_topic_id)
    last_done = int(cp.get("last_src_msg_id", 0))
    forwarded_count = int(cp.get("forwarded_count", 0))

    LOG.info("Start topic: src_chat=%s src_topic=%s (top_msg=%s) -> target_topic=%s (checkpoint last=%s, count=%s)",
             src_chat_id, src_topic_id, src_top_message_id, target_topic_id, last_done, forwarded_count)

    sem = asyncio.Semaphore(max(1, int(CONCURRENCY)))
    inflight = set()
    processed_since_snapshot = 0
    newest_id = last_done

    async def handle_one(mid: int):
        nonlocal forwarded_count, newest_id, processed_since_snapshot
        key = f"{src_chat_id}:{mid}"
        if key in forwarded:
            LOG.debug("Skipping already-forwarded %s", key)
            return
        async with sem:
            await asyncio.sleep(float(RATE_LIMIT_DELAY))
            await bot_forward_with_retry(
                bot=bot,
                target_chat_id=target_chat_id,
                source_chat_id=src_chat_id,
                message_id=mid,
                target_thread_id=target_topic_id,
            )
        forwarded.add(key)
        forwarded_count += 1
        if mid > newest_id:
            newest_id = mid
        processed_since_snapshot += 1

        if processed_since_snapshot >= int(SNAPSHOT_INTERVAL_MESSAGES):
            save_forwarded(forwarded)
            save_checkpoint(src_chat_id, src_topic_id, newest_id, forwarded_count)
            LOG.info("Snapshot: src_chat=%s src_topic=%s last=%s forwarded_count=%s", src_chat_id, src_topic_id, newest_id, forwarded_count)
            processed_since_snapshot = 0

    async for mid in iterate_topic_messages(client, src_chat_id, src_topic_id, src_top_message_id):
        if not mid:
            continue
        mid = int(mid)
        if mid <= last_done:
            continue

        t = asyncio.create_task(handle_one(mid))
        inflight.add(t)
        t.add_done_callback(lambda x: inflight.discard(x))

        while len(inflight) >= max(5, int(CONCURRENCY) * 10):
            done, _ = await asyncio.wait(inflight, return_when=asyncio.FIRST_COMPLETED)
            for d in done:
                exc = d.exception()
                if exc:
                    raise exc

    # drain
    if inflight:
        done, _ = await asyncio.wait(inflight)
        for d in done:
            exc = d.exception()
            if exc:
                raise exc

    # final snapshot
    save_forwarded(forwarded)
    save_checkpoint(src_chat_id, src_topic_id, newest_id, forwarded_count)
    LOG.info("Finished topic: src_chat=%s src_topic=%s last=%s forwarded_count=%s", src_chat_id, src_topic_id, newest_id, forwarded_count)
    return forwarded_count, newest_id


async def main():
    LOG.info("Starting tgd_bot_bulk_forward")
    state = load_state()
    target_chat_id = int(state["chat_ids"]["target"]["chat_id"])
    mappings: Dict[str, Dict] = state.get("mappings", {})

    forwarded = load_forwarded()
    LOG.info("Loaded forwarded_uids: %s", len(forwarded))

    client = TelegramClient(session or "tgd_user_session", api_id, api_hash)
    bot = Bot(token=bot_token)

    await client.start()
    LOG.info("Telethon client started")

    try:
        ordered = sorted(
            mappings.values(),
            key=lambda m: (int(m.get("source_chat_id", 0)), int(m.get("source_topic_id", 0))),
        )

        for m in ordered:
            src_chat_id = int(m["source_chat_id"])
            src_topic_id = int(m["source_topic_id"])
            tgt_topic_id = m.get("target_topic_id")
            tgt_topic_id = int(tgt_topic_id) if tgt_topic_id else None
            src_top_msg = m.get("source_top_message_id")

            try:
                await forward_topic(
                    client=client,
                    bot=bot,
                    target_chat_id=target_chat_id,
                    src_chat_id=src_chat_id,
                    src_topic_id=src_topic_id,
                    target_topic_id=tgt_topic_id,
                    forwarded=forwarded,
                    src_top_message_id=src_top_msg,
                )
            except FloodWaitError as e:
                sleep_s = int(e.seconds) + int(FLOODWAIT_BUFFER)
                LOG.warning("Telethon FloodWait: sleeping %ss", sleep_s)
                await asyncio.sleep(sleep_s)
                # retry
                await forward_topic(
                    client=client,
                    bot=bot,
                    target_chat_id=target_chat_id,
                    src_chat_id=src_chat_id,
                    src_topic_id=src_topic_id,
                    target_topic_id=tgt_topic_id,
                    forwarded=forwarded,
                    src_top_message_id=src_top_msg,
                )
            except TelegramBadRequest as e:
                LOG.error("BadRequest forwarding topic src_chat=%s src_topic=%s -> target_topic=%s: %s", src_chat_id, src_topic_id, tgt_topic_id, e)
                continue

    finally:
        save_forwarded(forwarded)
        await client.disconnect()
        await bot.session.close()
        LOG.info("Done. Persisted %s forwarded_uids to %s", len(forwarded), FORWARDED_PATH)


if __name__ == "__main__":
    asyncio.run(main())
