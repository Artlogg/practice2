CREATE TABLE inbox (
 receipt_id BIGSERIAL PRIMARY KEY,
 received_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 payload JSONB NOT NULL,
 status TEXT NOT NULL DEFAULT 'pending'
   CHECK (status IN ('pending','processed','duplicate','invalid','conflict')),
 reason TEXT,
 processed_at TIMESTAMPTZ
);
CREATE INDEX inbox_pending ON inbox(receipt_id) WHERE status='pending';
CREATE TABLE events (
 event_id TEXT PRIMARY KEY,
 device_id TEXT NOT NULL,
 event_time TIMESTAMPTZ NOT NULL,
 temperature NUMERIC NOT NULL CHECK (temperature BETWEEN -100 AND 100),
 receipt_id BIGINT NOT NULL REFERENCES inbox(receipt_id)
);
CREATE INDEX events_by_time ON events(event_time);
CREATE VIEW live_daily AS
SELECT (event_time AT TIME ZONE 'UTC')::date AS day, device_id,
 count(*) AS event_count, sum(temperature) AS temperature_sum,
 avg(temperature) AS temperature_avg, min(temperature) AS temperature_min,
 max(temperature) AS temperature_max
FROM events GROUP BY 1,2;
CREATE TABLE daily_reports (
 day DATE NOT NULL, device_id TEXT NOT NULL,
 event_count BIGINT NOT NULL, temperature_sum NUMERIC NOT NULL,
 temperature_avg NUMERIC NOT NULL, temperature_min NUMERIC NOT NULL,
 temperature_max NUMERIC NOT NULL, rebuilt_at TIMESTAMPTZ NOT NULL,
 PRIMARY KEY(day,device_id)
);
CREATE VIEW quarantine AS
SELECT receipt_id, received_at, payload, status, reason FROM inbox
WHERE status IN ('invalid','conflict');
