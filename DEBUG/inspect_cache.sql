-- inspect_cache.sql
-- Usage: sqlite3 message_cache.db -init inspect_cache.sql ".exit"
-- Or run specific queries with: sqlite3 message_cache.db "<query>"

-- 1) Anzahl Gesamtreihen & Anzahl ohne reply_to_top_id
SELECT
  (SELECT COUNT(1) FROM messages) AS total_messages,
  (SELECT COUNT(1) FROM messages WHERE reply_to_top_id IS NULL) AS without_reply_to_top;

-- 2) Top 50 reply_to_top_id values by message count (most populous topics)
SELECT reply_to_top_id, COUNT(1) AS cnt
FROM messages
WHERE reply_to_top_id IS NOT NULL
GROUP BY reply_to_top_id
ORDER BY cnt DESC
LIMIT 50;

-- 3) For a given top-message id, list message ids (oldest->newest)
-- Replace :TOP_ID with actual number, e.g. 17503
SELECT msg_id, reply_to_top_id, date_ts
FROM messages
WHERE chat_id = -1002324796452 AND reply_to_top_id = 2
ORDER BY msg_id ASC
LIMIT 200;

-- 4) Show example messages with NULL reply_to_top_id (inspect why they are unassigned)
SELECT msg_id, reply_to_top_id, date_ts
FROM messages
WHERE chat_id = -1002324796452 AND reply_to_top_id IS NULL
ORDER BY msg_id DESC
LIMIT 50;

SELECT * from messages WHEre reply_to_top_id = 2;
-- 5) Show distribution of reply_to_top_id counts (for quick histogram)
SELECT
  CASE
    WHEN cnt >= 1000 THEN '>=1000'
    WHEN cnt >= 500 THEN '500-999'
    WHEN cnt >= 200 THEN '200-499'
    WHEN cnt >= 50 THEN '50-199'
    WHEN cnt >= 10 THEN '10-49'
    ELSE '<10'
  END as bucket,
  COUNT(1) as topics_in_bucket
FROM (
  SELECT reply_to_top_id, COUNT(1) AS cnt
  FROM messages
  WHERE reply_to_top_id IS NOT NULL
  GROUP BY reply_to_top_id
)
GROUP BY bucket
ORDER BY bucket DESC;
