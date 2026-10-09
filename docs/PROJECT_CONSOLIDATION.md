# Projektkonsolidierung

Stand: 2026-10-09

## Ziel

Die Varianten aus `/mnt/tgd`, `/mnt/with_bot`, `/mnt/telegram` und `/mnt/tgd142`
wurden fachlich zusammengeführt. Der kanonische Arbeitsstand liegt in
`/mnt/Telegram` und verwendet das GitHub-Projekt
`palbiez/telegram_forward_topics`.

## Gewählte Basis

`/mnt/with_bot` wurde als Basis gewählt, weil dieses Verzeichnis bereits auf
`git@github.com:palbiez/telegram_forward_topics.git` zeigt und die neuere
Telethon-/aiogram-Linie enthält:

- `Telethon==1.42.0`
- `aiogram==3.24.0`

Die älteren Varianten `/mnt/tgd` und `/mnt/telegram` nutzten Telethon 1.41 und
enthalten überwiegend ältere oder explorative Skripte. `/mnt/tgd142` gehört zur
älteren Repository-Linie `telegram_group_forward_and_dedup` und wird separat als
archiviert markiert.

## Nicht synchronisierte lokale Daten

Folgende Dateitypen bleiben bewusst lokal und werden nicht in Git aufgenommen:

- Telegram-Session-Dateien (`*.session`)
- echte Konfigurationen (`*.conf`, `.env`)
- State-/Checkpoint-/Deduplizierungsdaten (`state*.json`, `forwarded_uids.json`,
  `checkpoints/`)
- SQLite-/Cache-Datenbanken (`*.db`, `*.sqlite`)
- Logs (`logs/`, `*.log`)
- venvs (`venv/`, `.venv/`)

## Zusammengeführte Funktionsteile

- State-Aufbau mit Telethon und Bot-API-Topic-Erstellung: `tgd_build_state.py`
- Bulk-Forwarding mit Bot API und Resume-Daten: `tgd_bot_bulk_forward.py`
- SQLite-basierte Cache-/Debug-Helfer: `tgd_build_sqlite.py`,
  `tgd_forward_from_db.py`, `inspect_messages.py`
- Fortschrittsanzeige und Mitgliedschafts-/Forwarding-Diagnose:
  `tgd_progress.py`, `bot_is_member.py`
- sichere QR-Login-Hilfe ohne hartcodierte Credentials: `qr_code.py`

## Abhängigkeiten und venv

Die bisherigen venvs waren ähnlich, aber nicht identisch. Der konsolidierte
Stand verwendet eine einzelne venv mit den Paketen aus `requirements.txt`.
Damit bleiben Telethon 1.42 und aiogram 3.24 erhalten; ergänzende Hilfspakete
aus der alten QR-/Dedup-Linie (`qrcode`, `pillow`, `RapidFuzz`, `tqdm`) sind
ebenfalls enthalten.

## Betriebsablauf

1. `cp tgd_configuration.example tgd_configuration.conf`
2. echte Werte lokal in `tgd_configuration.conf` eintragen
3. `python -m venv venv`
4. `venv/bin/python -m pip install -r requirements.txt`
5. `venv/bin/python qr_code.py`
6. `venv/bin/python tgd_build_state.py`
7. `venv/bin/python tgd_bot_bulk_forward.py`

## Hinweise zur alten Repository-Linie

Das Repository `palbiez/telegram_group_forward_and_dedup` wird nicht als
kanonischer Stand weitergeführt. Der lokale Stand wurde mit einer
Archivierungsnotiz versehen, weil die Weiterarbeit nach den vorhandenen
Hinweisen wegen Telegram-/Telethon-Kompatibilitätsproblemen in Richtung der
Telethon-1.42-/Bot-API-Variante verschoben wurde.
