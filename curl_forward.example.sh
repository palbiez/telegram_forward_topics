#!/usr/bin/env bash
set -euo pipefail

: "${BOT_TOKEN:?Set BOT_TOKEN in your shell environment}"
: "${CHAT_ID:?Set CHAT_ID, for example -1001234567890}"
: "${MESSAGE_THREAD_ID:?Set MESSAGE_THREAD_ID}"

curl -s -X POST "https://api.telegram.org/bot${BOT_TOKEN}/sendMessage" \
  -H "Content-Type: application/json" \
  -d "{\"chat_id\":${CHAT_ID},\"message_thread_id\":${MESSAGE_THREAD_ID},\"text\":\"test write access\"}"
