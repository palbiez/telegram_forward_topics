#!/usr/bin/env python3
# tgd_build_sqlite.py
"""
Robuster Builder für tgd_messages.db

- Akzeptiert tgd_config.SOURCE_GROUPS (Liste) oder tgd_config.SOURCE_GROUP (Einzelwert).
- Iteriert alle angegebenen Quellen, resolved Entities sauber (auch wenn get_entity eine Liste zurückgibt).
- Speichert Nachrichten in SQLite mit Indizes auf topic_id und date_ts.
- Batch-Inserts (BATCH_SIZE) + INSERT OR IGNORE für idempotentes Wiederholen.
"""

from __future__ import annotations
import sqlite3
import json
import logging
import asyncio
from pathlib import Path
from typing import Optional, Sequence, List, Any

from telethon import TelegramClient
import tgd_config as cfg

# Config / Pfade
DB_PATH = Path("tgd_messages.db")
BATCH_SIZE = getattr(cfg, "DB_BATCH_SIZE", 500)

api_id = cfg.api_id
api_hash = cfg.api_hash
session = cfg.session
# support both names: SOURCE_GROUPS (list) or SOURCE_GROUP (single)
if hasattr(cfg, "SOURCE_GROUPS"):
    SOURCE_GROUPS = cfg.SOURCE_GROUPS
elif hasattr(cfg, "SOURCE_GROUP"):
    SOURCE_GROUPS = [cfg.SOURCE_GROUP]
else:
    SOURCE_GROUPS = []

# Logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s: %(message)s")
LOG = logging.getLogger("tgd_build_sqlite")

# DB helpers
def init_db(conn: sqlite3.Connection) -> None:
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("""
    CREATE TABLE IF NOT EXISTS messages (
        source_chat_id INTEGER NOT NULL,
        msg_id INTEGER NOT NULL,
        topic_id INTEGER,
        media_group_id TEXT,
        is_album INTEGER DEFAULT 0,
        date_ts INTEGER,
        raw TEXT,
        PRIMARY KEY (source_chat_id, msg_id)
    )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_topic ON messages(topic_id);")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_date ON messages(date_ts);")
    conn.commit()

def _resolve_entities_normalized(ent_or_list: Any) -> List[Any]:
    """
    Normalize get_entity return: single entity -> [entity], list -> list
    """
    if ent_or_list is None:
        return []
    # Telethon often returns a single object or a list/tuple of objects
    if isinstance(ent_or_list, (list, tuple)):
        return list(ent_or_list)
    return [ent_or_list]

# robust helper: get topic id for a message
def _extract_topic_id_from_msg(m):
    # Telethon message properties that can carry thread/topic id:
    # - message_thread_id (preferred)
    # - reply_to_top_id (older/fallback)
    # - top_msg_id (rare)
    for attr in ("message_thread_id", "reply_to_top_id", "top_msg_id"):
        try:
            val = getattr(m, attr, None)
        except Exception:
            val = None
        if val:
            try:
                return int(val)
            except Exception:
                # sometimes value might be an object - best-effort conversion
                try:
                    return int(str(val))
                except Exception:
                    continue
    return None
async def build(conn: sqlite3.Connection, client: TelegramClient, source_refs: Sequence[str]):
    if not source_refs:
        LOG.error("Keine SOURCE_GROUPS konfiguriert. Bitte tgd_config prüfen.")
        return

    total_inserted = 0
    for src_ref in source_refs:
        if not src_ref:
            continue
        LOG.info("Resolving source reference: %s", src_ref)
        ent = await client.get_entity(src_ref)
        ents = _resolve_entities_normalized(ent)
        if not ents:
            LOG.warning("Konnte keine Entity für %s auflösen; überspringe", src_ref)
            continue

        # Wenn get_entity mehrere Entities zurückgibt, iteriere über alle
        for single_ent in ents:
            try:
                src_id = int(getattr(single_ent, "id"))
            except Exception as e:
                LOG.warning("Konnte id für entity %r nicht ermitteln: %s; überspringe", single_ent, e)
                continue

            LOG.info("Scanne Quelle %s (id=%s)", src_ref, src_id)
            buffer = []
            inserted_for_source = 0

            # iter_messages reverse=False => älteste zuerst (praktisch für Reihenfolge)
            async for m in client.iter_messages(single_ent, reverse=False):
                if getattr(m, "id", None) is None:
                    continue
                msg_id = int(m.id)
                topic_id = _extract_topic_id_from_msg(m)
                media_group = getattr(m, "grouped_id", None)
                is_album = 1 if media_group is not None else 0
                date_ts = int(getattr(m, "date").timestamp()) if getattr(m, "date", None) else None
                raw = json.dumps({"text": getattr(m, "message", None)}, ensure_ascii=False)

                buffer.append((src_id, msg_id, int(topic_id) if topic_id is not None else None,
                               str(media_group) if media_group is not None else None,
                               is_album, date_ts, raw))

                if len(buffer) >= BATCH_SIZE:
                    with conn:
                        conn.executemany(
                            "INSERT OR IGNORE INTO messages(source_chat_id,msg_id,topic_id,media_group_id,is_album,date_ts,raw) VALUES(?,?,?,?,?,?,?)",
                            buffer
                        )
                    inserted_for_source += len(buffer)
                    total_inserted += len(buffer)
                    LOG.info("Inserted %d rows for source %s (running total %d)", len(buffer), src_ref, inserted_for_source)
                    buffer = []

            # flush remainder
            if buffer:
                with conn:
                    conn.executemany(
                        "INSERT OR IGNORE INTO messages(source_chat_id,msg_id,topic_id,media_group_id,is_album,date_ts,raw) VALUES(?,?,?,?,?,?,?)",
                        buffer
                    )
                inserted_for_source += len(buffer)
                total_inserted += len(buffer)
                LOG.info("Final insert %d rows for source %s (total for this source %d)", len(buffer), src_ref, inserted_for_source)

    LOG.info("DB build finished — total inserted rows: %d", total_inserted)

async def main():
    conn = sqlite3.connect(str(DB_PATH), timeout=30, isolation_level=None)
    init_db(conn)

    client = TelegramClient(session, api_id, api_hash)
    await client.start()
    try:
        await build(conn, client, SOURCE_GROUPS)
    finally:
        await client.disconnect()
        conn.close()
        LOG.info("Done")

if __name__ == "__main__":
    asyncio.run(main())
