# inspect_messages.py
import asyncio
import json
from pathlib import Path

from telethon import TelegramClient
from tgd_config import api_id, api_hash, session

OUT = Path("inspect_sample.json")

EXAMPLES = {
    # chat_id: [list of sample message ids]
    -1002324796452: [17503, 17502, 17501, 17499, 17458, 17459]  # passe an / erweitere falls nötig
}

async def main():
    client = TelegramClient(session or "tgd_user_session", api_id, api_hash)
    await client.start()
    out = {}
    for chat_id, mids in EXAMPLES.items():
        out[str(chat_id)] = {}
        # get_messages accepts list of ids
        try:
            msgs = await client.get_messages(entity=int(chat_id), ids=[int(m) for m in mids])
        except Exception as e:
            print("get_messages failed for", chat_id, e)
            continue

        # If a single Message was returned when only one id given, normalize to list
        if not isinstance(msgs, (list, tuple)):
            msgs = [msgs]

        for m in msgs:
            if m is None:
                out[str(chat_id)][str(getattr(m, 'id', 'None'))] = {"missing": True}
                continue
            try:
                d = m.to_dict()
            except Exception:
                # fallback: build a dict of interesting attributes
                d = {}
                for attr in dir(m):
                    if attr.startswith("_"):
                        continue
                    try:
                        v = getattr(m, attr)
                        # skip callables and big/complex objects
                        if callable(v):
                            continue
                        d[attr] = str(v)
                    except Exception:
                        d[attr] = "<error>"
            # add repr of specific fields for quick glance
            info = {
                "id": getattr(m, "id", None),
                "message_thread_id": getattr(m, "message_thread_id", None),
                "reply_to": getattr(m, "reply_to", None),
                "reply_to_top_id": getattr(m, "reply_to_top_id", None),
                "action": getattr(m, "action", None),
                "to_dict_sample_keys": {k: d.get(k) for k in list(d.keys())[:20]},
            }
            out[str(chat_id)][str(m.id)] = info

    OUT.write_text(json.dumps(out, indent=2, ensure_ascii=False), encoding="utf-8")
    print("Wrote", OUT)
    await client.disconnect()

if __name__ == "__main__":
    asyncio.run(main())
