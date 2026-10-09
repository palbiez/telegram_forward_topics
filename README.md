# Telegram Topic Forward Migration (Telethon 1.42 + Bot API)

Kanonischer konsolidierter Stand fuer die zusammengefuehrten lokalen Varianten
`tgd`, `with_bot`, `telegram` und `tgd142`. Details zur Konsolidierung stehen in
`docs/PROJECT_CONSOLIDATION.md`.

This project migrates messages (including media) from one or more **source forum topics** into a **target forum group**, preserving topic routing.

Key constraints (by design)

* **No download/re-upload of media**: forwarding is done via **Bot API** (`forwardMessage`) so Telegram keeps original media and forward labels.
* **Telethon is used only for discovery + enumeration** (invite resolution, topic listing, iterating message IDs).
* **Resume-safe** for large migrations (>12k messages) using persisted progress files.

---

## 1. Requirements

* Python 3.10+
* `telethon==1.42`
* `aiogram>=3`

Install:

```bash
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

---

## 2. Configuration

Copy `tgd_configuration.example` to `tgd_configuration.conf` next to `tgd_config.py` and fill values:

* `[telegram] api_id / api_hash / session / bot_token` — Telethon user session and bot Token
* `[groups] target_group / source_groups` — **invite links** or `@usernames` are accepted
* `[forwarding] ...` — rate limiting and persistence settings

`tgd_configuration.conf`, Telegram session files, logs, local databases,
checkpoints and state files are ignored intentionally and must not be committed.


---

## 3. Step-by-step runbook

### Step A — Build / update `state.json`

This resolves invite links to chat IDs, lists forum topics, creates base topic mappings, and (optionally) auto-creates missing target topics via Bot API.

```bash
python tgd_build_state.py
```

Outputs:

* `state.json` — contains `chat_ids`, topic inventories, and `mappings` keyed by `source_topic_id`.
* `logs/tgd_build_state.log`

### Step B — Forward messages (resume-safe)

```bash
python tgd_bot_bulk_forward.py
```

Outputs:

* `forwarded_uids.json` — de-dup / resume file (`"<source_chat_id>:<message_id>": true`)
* `checkpoints/cp_<src_chat_id>_<src_topic_id>.json` — per-topic last processed message ID
* `logs/tgd_bot_bulk_forward.log`

Re-running the script will continue from the last checkpoints.

---

## 4. Operational notes

### Permissions

* **Bot**: Admin in all source + target groups. If you want auto topic creation, grant `can_manage_topics` in the target group.
* **Telethon user**: must be able to join/read all source groups; the builder can import invite links.

### Rate limiting

For large migrations, keep `rate_limit_delay` conservative (e.g. 0.8–1.5 seconds). If you hit 429, `aiogram` raises `TelegramRetryAfter`; the forwarder sleeps accordingly.

### Partitioning / parallelism

`concurrency` exists, but Telegram rate limits are the usual bottleneck. If you need parallelism, run multiple instances with **disjoint topic sets** and separate `forwarded_uids.json` files.

---

## 5. systemd unit (example)

Create `/etc/systemd/system/tgd-forward.service` (adjust paths and user):

```ini
[Unit]
Description=Telegram Topic Forward Migration
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=youruser
WorkingDirectory=/opt/tgd
Environment=BOT_TOKEN=123456:ABC-DEF...
ExecStart=/usr/bin/python3 /opt/tgd/tgd_bot_bulk_forward.py
Restart=always
RestartSec=10

# Hardening (optional)
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=full
ProtectHome=true

[Install]
WantedBy=multi-user.target
```

Enable and start:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now tgd-forward.service
sudo systemctl status tgd-forward.service
```

Logs:

```bash
journalctl -u tgd-forward.service -f
```
