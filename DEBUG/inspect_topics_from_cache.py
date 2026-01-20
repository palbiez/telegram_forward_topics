# inspect_topics_from_cache.py
#!/usr/bin/env python3
import json
import sqlite3
from pathlib import Path
from typing import List, Dict, Optional

STATE_PATH = Path("state.json")
DB_PATH = Path("message_cache.db")

def load_state():
    return json.loads(STATE_PATH.read_text(encoding="utf-8"))

def query(sql, params=()):
    conn = sqlite3.connect(str(DB_PATH))
    cur = conn.cursor()
    cur.execute(sql, params)
    rows = cur.fetchall()
    conn.close()
    return rows

def example_msg_ids_for_topic_by_thread(topic_id: int, limit=10):
    rows = query("SELECT msg_id FROM messages WHERE message_thread_id = ? ORDER BY msg_id ASC LIMIT ?", (topic_id, limit))
    return [r[0] for r in rows]

def example_msg_ids_for_topic_by_replytop(top_msg_id: int, limit=10):
    # this assumes you stored reply_to_top_id in column reply_to_top_id
    rows = query("SELECT msg_id FROM messages WHERE reply_to_top_id = ? ORDER BY msg_id ASC LIMIT ?", (top_msg_id, limit))
    return [r[0] for r in rows]

def example_msg_ids_for_topic_by_replyto_msg(top_msg_id: int, limit=10):
    rows = query("SELECT msg_id FROM messages WHERE msg_id = ? OR reply_to_msg_id = ? ORDER BY msg_id ASC LIMIT ?", (top_msg_id, top_msg_id, limit))
    return [r[0] for r in rows]

def count_by_heuristics(src_chat_id: int, source_topic_id: int, src_top_message_id: Optional[int]):
    results = {}
    # 1) message_thread_id exact match
    r = query("SELECT COUNT(1) FROM messages WHERE chat_id = ? AND message_thread_id = ?", (src_chat_id, source_topic_id))
    results['by_thread_count'] = r[0][0] if r else 0

    # 2) reply_to_top_id matches top_message (if present)
    if src_top_message_id:
        r = query("SELECT COUNT(1) FROM messages WHERE chat_id = ? AND reply_to_top_id = ?", (src_chat_id, src_top_message_id))
        results['by_reply_to_top_count'] = r[0][0] if r else 0
    else:
        results['by_reply_to_top_count'] = 0

    # 3) messages whose reply_to_msg_id == top_message_id (if field exists)
    try:
        r = query("SELECT COUNT(1) FROM messages WHERE chat_id = ? AND reply_to_msg_id = ?", (src_chat_id, src_top_message_id))
        results['by_reply_to_msg_count'] = r[0][0] if r else 0
    except Exception:
        results['by_reply_to_msg_count'] = None

    return results

def main():
    state = load_state()
    mappings = state.get("mappings", {})
    print("DB:", DB_PATH, "state:", STATE_PATH)
    for k, m in mappings.items():
        src_chat_id = m.get("source_chat_id")
        src_topic_id = m.get("source_topic_id")
        top_msg = m.get("source_top_message_id")
        title = m.get("source_title")
        print("----")
        print(f"Mapping key={k} title={title!r} src_chat={src_chat_id} src_topic={src_topic_id} top_msg={top_msg}")
        stats = count_by_heuristics(src_chat_id, src_topic_id, top_msg)
        print("Stats:", stats)
        print("Examples:")
        print(" by_thread:", example_msg_ids_for_topic_by_thread(src_topic_id, limit=6))
        if top_msg:
            print(" by_reply_to_top:", example_msg_ids_for_topic_by_replytop(top_msg, limit=6))
            print(" by_reply_to_msg:", example_msg_ids_for_topic_by_replyto_msg(top_msg, limit=6))
    print("Done.")

if __name__ == '__main__':
    main()
