SELECT
  COUNT(1) AS total_messages,
  SUM(CASE WHEN message_thread_id IS NULL THEN 1 ELSE 0 END) AS without_thread
FROM messages;


SELECT message_thread_id, COUNT(1) AS cnt
FROM messages
WHERE message_thread_id IS NOT NULL
GROUP BY message_thread_id
ORDER BY cnt DESC
LIMIT 50;


-- Anzahl nach reply_to_top_id
SELECT message_thread_id AS thread, COUNT(1) AS cnt
FROM messages
WHERE message_thread_id IS NULL AND reply_to_top_id IS NOT NULL
GROUP BY reply_to_top_id
ORDER BY cnt DESC
LIMIT 50;

-- Suchen nach Nachrichten, deren reply_to_msg_id gleich einem bekannten top_message ist
SELECT m.msg_id, m.reply_to_top_id, m.date_ts
FROM messages m
JOIN (
  -- ersetze die Liste durch eine kleine Auswahl von top_message_ids
  SELECT 17503 AS top_msg UNION SELECT 17458 UNION SELECT 17386
) tm ON m.reply_to_top_id = tm. top_msg
LIMIT 200;
