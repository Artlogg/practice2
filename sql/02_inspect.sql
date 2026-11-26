-- Run individual SELECT statements in DBeaver or psql.
SELECT receipt_id, payload->>'event_id' AS event_id, status, reason
FROM inbox ORDER BY receipt_id;
SELECT * FROM events ORDER BY event_time;
SELECT * FROM live_daily ORDER BY day, device_id;
SELECT * FROM daily_reports ORDER BY day, device_id;
SELECT * FROM quarantine ORDER BY receipt_id;
SELECT status, count(*) FROM inbox GROUP BY status ORDER BY status;
