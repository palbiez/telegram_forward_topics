# check_msg_with_telethon.py
import asyncio
import json
from telethon import TelegramClient
from tgd_config import api_id, api_hash, session
from datetime import datetime

# Anpassung: Chat und IDs hier setzen
CHAT_ID = -1002324796452
MIDS = [17503, 17458, 17459]  # Beispiel-IDs, anpassen

def safe_val(v):
    """Konvertiere nicht-serialisierbare Typen in serialisierbare Repräsentationen."""
    if v is None:
        return None
    if isinstance(v, datetime):
        return v.isoformat()
    try:
        # Primitive Typen unverändert
        json.dumps(v)
        return v
    except Exception:
        return str(v)

async def main():
    client = TelegramClient(session or "tgd_user_session", api_id, api_hash)
    await client.start()
    try:
        msgs = await client.get_messages(entity=int(CHAT_ID), ids=MIDS)
        # normalize to list
        if not isinstance(msgs, (list, tuple)):
            msgs = [msgs]
        out = {}
        for idx, m in enumerate(msgs):
            if m is None:
                out[f"missing_{MIDS[idx] if idx < len(MIDS) else idx}"] = {"present": False}
                continue

            info = {
                "id": safe_val(getattr(m, "id", None)),
                "date_iso": safe_val(getattr(m, "date", None)),
                "message_thread_id": safe_val(getattr(m, "message_thread_id", None)),
                "reply_to_top_id": safe_val(getattr(m, "reply_to_top_id", None)),
                "action": safe_val(getattr(getattr(m, "action", None), "__class__", None).__name__ if getattr(m, "action", None) else None),
                "from_id": safe_val(getattr(getattr(m, "from_id", None), "user_id", None) or getattr(m, "from_id", None)),
                "raw_preview": None,
            }
            # safe preview of message text / media summary
            try:
                txt = getattr(m, "message", None)
                if txt:
                    info["raw_preview"] = txt if len(txt) <= 300 else txt[:300] + "…"
            except Exception:
                info["raw_preview"] = None

            # Add small sample of to_dict keys if possible, sanitized
            try:
                d = m.to_dict()
                sample = {}
                for k in list(d.keys())[:20]:
                    sample[k] = safe_val(d.get(k))
                info["to_dict_sample"] = sample
            except Exception:
                info["to_dict_sample"] = None

            out[str(m.id)] = info

        print(json.dumps(out, indent=2, ensure_ascii=False))
    finally:
        await client.disconnect()

if __name__ == "__main__":
    asyncio.run(main())
´´ 