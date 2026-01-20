# tgd_progress.py
# Quick progress reporter for a migration run.

import json
from pathlib import Path

from tgd_config import STATE_FILE, PERSIST_FORWARDED_UIDS_FILE, CHECKPOINT_DIR


STATE_PATH = Path(STATE_FILE or "state.json")
FORWARDED_PATH = Path(PERSIST_FORWARDED_UIDS_FILE or "forwarded_uids.json")
CP_DIR = Path(CHECKPOINT_DIR or "checkpoints")


def main():
    if not STATE_PATH.exists():
        raise SystemExit(f"Missing {STATE_PATH}. Run tgd_build_state.py first.")
    state = json.loads(STATE_PATH.read_text(encoding="utf-8"))
    mappings = state.get("mappings", {})

    forwarded_count = 0
    if FORWARDED_PATH.exists():
        forwarded_count = len(json.loads(FORWARDED_PATH.read_text(encoding="utf-8")))

    cps = sorted(CP_DIR.glob("cp_*.json")) if CP_DIR.exists() else []
    cp_total = 0
    last_updates = []
    for p in cps:
        obj = json.loads(p.read_text(encoding="utf-8"))
        cp_total += int(obj.get("forwarded_count", 0))
        last_updates.append((p.name, int(obj.get("last_src_msg_id", 0)), int(obj.get("forwarded_count", 0))))

    print(f"Topics in mappings: {len(mappings)}")
    print(f"Forwarded unique messages (forwarded_uids.json): {forwarded_count}")
    print(f"Checkpoint forwarded_count sum: {cp_total}")
    print()
    print("Latest checkpoints (file, last_src_msg_id, forwarded_count):")
    for row in last_updates[-10:]:
        print("  ", row)


if __name__ == "__main__":
    main()
