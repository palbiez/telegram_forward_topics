#!/usr/bin/env python3
# tgd_forward_from_db.py
"""
Forward messages per topic from SQLite DB to TARGET_GROUP (General / no topic).
Verwendet tgd_messages.db und tgd_topic_forward_state.json / DB-Table.
"""
from __future__ import annotations
import sqlite3
import json
import logging
import asyncio
from pathlib import Path
from typing import List, Optional

from telethon import TelegramClient, errors
import tgd_config as cfg

DB_PATH = Path("tgd_messages.db")
STATE_FILE = Path("tgd_topic_forward_state.json")
BATCH_FORWARD = 25  # Anzahl messages pro forward call ggf. anpassen
RATE_DELAY = getattr(cfg, "RATE_LIMIT_DELAY", 0.5)

LOG = logging.getLogger("tgd_forward_db")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

api_id = cfg.api_id
api_hash = cfg.api_hash
session = cfg.session
SOURCE_GROUPS = cfg.SOURCE_GROUPS
TARGET_GROUP = cfg.TARGET_GROUP

def load_state():
    if STATE_FILE.exists():
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    return {"topics_done": [], "topic_offsets": {}}  # topic_offsets: topic_id -> last_msg_id_forwarded

async def forward_msgs(client: TelegramClient, target_entity, source_chat_id: int, msg_ids: List[int]):
    # Telethon's forward_messages can accept a list
    try:
        await client.forward_messages(entity=target_entity, messages=msg_ids, from_peer=source_chat_id)
        return True
    except errors.FloodWaitError as e:
        LOG.warning("FloodWait %s seconds", e.seconds)
        await asyncio.sleep(e.seconds + 2)
        return await forward_msgs(client, target_entity, source_chat_id, msg_ids)
    except Exception as e:
        LOG.exception("Forward failed: %s", e)
        return False

async def main():
    state = load_state()
    conn = sqlite3.connect(str(DB_PATH))
    conn.row_factory = sqlite3.Row

    client = TelegramClient(session, api_id, api_hash)
    await client.start()
    src_ent = await client.get_entity(SOURCE_GROUPS[0])
    tgt_ent = await client.get_entity(TARGET_GROUP)
    src_id = int(getattr(src_ent, "id"))

    # list distinct topic ids from DB (skip NULL)
    cur = conn.execute("SELECT DISTINCT topic_id FROM messages WHERE source_chat_id = ? AND topic_id IS NOT NULL", (src_id,))
    topic_rows = [r["topic_id"] for r in cur.fetchall()]
    topic_rows_sorted = sorted([int(x) for x in topic_rows])

    for topic_id in topic_rows_sorted:
        if topic_id in state["topics_done"]:
            LOG.info("Topic %s already done, skipping", topic_id)
            continue

        # resolve title from DB (or fallback)
        r = conn.execute("SELECT raw FROM messages WHERE source_chat_id = ? AND topic_id = ? LIMIT 1", (src_id, topic_id)).fetchone()
        title = None
        if r and r["raw"]:
            try:
                j = json.loads(r["raw"])
                title = j.get("text")  # if stored; else you'll need to extract title differently
            except Exception:
                title = None
        title = title or f"Topic {topic_id}"

        LOG.info("Processing topic %s -> title: %s", topic_id, title)

        # 1) post header
        header = await client.send_message(tgt_ent, title)
        await asyncio.sleep(RATE_DELAY)

        # 2) select msg ids for topic ordered by date (asc)
        offset_last = state["topic_offsets"].get(str(topic_id), 0)
        # We assume message ids increase with time — but to be safe use date_ts order if available:
        rows = conn.execute("""
            SELECT msg_id FROM messages
            WHERE source_chat_id = ? AND topic_id = ?
            ORDER BY date_ts ASC, msg_id ASC
        """, (src_id, topic_id)).fetchall()
        msg_ids_all = [int(r["msg_id"]) for r in rows]

        # if offset_last set, filter to after last forwarded
        if offset_last:
            if offset_last in msg_ids_all:
                start_index = msg_ids_all.index(offset_last) + 1
                msg_ids_all = msg_ids_all[start_index:]
            # else if not found, we keep all (defensive)

        LOG.info("Found %d messages to forward for topic %s", len(msg_ids_all), topic_id)

        # chunked forwarding
        i = 0
        while i < len(msg_ids_all):
            chunk = msg_ids_all[i:i+BATCH_FORWARD]
            success = await forward_msgs(client, tgt_ent, src_id, chunk)
            if not success:
                LOG.error("Chunk failed for topic %s at index %d", topic_id, i)
                break
            # update offset
            state["topic_offsets"][str(topic_id)] = int(chunk[-1])
            # persist state
            STATE_FILE.write_text(json.dumps(state, indent=2, ensure_ascii=False), encoding="utf-8")
            i += len(chunk)
            await asyncio.sleep(RATE_DELAY)

        # 3) post footer
        await client.send_message(tgt_ent, f"Ende {title}")
        await asyncio.sleep(RATE_DELAY)

        state["topics_done"].append(topic_id)
        STATE_FILE.write_text(json.dumps(state, indent=2, ensure_ascii=False), encoding="utf-8")
        LOG.info("Completed topic %s", topic_id)

    LOG.info("All topics processed")
    await client.disconnect()
    conn.close()

if __name__ == "__main__":
    import asyncio
    asyncio.run(main())
