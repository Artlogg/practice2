import json
import sys
import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

import psycopg
from psycopg.types.json import Jsonb

def db():
    return psycopg.connect(connect_timeout=10)

def receive(payload):
    # Returning from this function acknowledges a COMMITTED durable receipt.
    with db() as conn:
        row = conn.execute(
            "INSERT INTO inbox(payload) VALUES (%s) RETURNING receipt_id",
            (Jsonb(payload),)).fetchone()
    return row[0]

def normalize(payload):
    if not isinstance(payload, dict):
        raise ValueError("JSON object required")
    event_id, device_id = payload.get("event_id"), payload.get("device_id")
    if not isinstance(event_id, str) or not event_id.strip() or len(event_id) > 100:
        raise ValueError("invalid event_id")
    if not isinstance(device_id, str) or not device_id.strip() or len(device_id) > 100:
        raise ValueError("invalid device_id")
    raw_time = payload.get("event_time")
    if not isinstance(raw_time, str):
        raise ValueError("event_time must be ISO-8601 with timezone")
    event_time = datetime.fromisoformat(raw_time.replace("Z", "+00:00"))
    if event_time.tzinfo is None:
        raise ValueError("event_time must include timezone")
    temperature = Decimal(str(payload.get("temperature")))
    if not temperature.is_finite() or not Decimal("-100") <= temperature <= Decimal("100"):
        raise ValueError("temperature out of range")
    return event_id, device_id, event_time.astimezone(timezone.utc), temperature

def process_once(fail_before_commit=False):
    with db() as conn:
        receipts = conn.execute(
            "SELECT receipt_id,payload FROM inbox WHERE status='pending' "
            "ORDER BY receipt_id FOR UPDATE SKIP LOCKED LIMIT 100").fetchall()
        for receipt_id, payload in receipts:
            try:
                values = normalize(payload)
            except (ValueError, TypeError, InvalidOperation, OverflowError) as error:
                conn.execute("UPDATE inbox SET status='invalid',reason=%s,"
                             "processed_at=clock_timestamp() WHERE receipt_id=%s",
                             (str(error), receipt_id))
                continue
            inserted = conn.execute(
                "INSERT INTO events(event_id,device_id,event_time,temperature,receipt_id) "
                "VALUES (%s,%s,%s,%s,%s) ON CONFLICT(event_id) DO NOTHING "
                "RETURNING event_id", (*values, receipt_id)).fetchone()
            status, reason = "processed", None
            if inserted is None:
                existing = conn.execute(
                    "SELECT event_id,device_id,event_time,temperature FROM events "
                    "WHERE event_id=%s", (values[0],)).fetchone()
                status = "duplicate" if existing == values else "conflict"
                if status == "conflict":
                    reason = "same event_id has a different payload"
            conn.execute("UPDATE inbox SET status=%s,reason=%s,"
                         "processed_at=clock_timestamp() WHERE receipt_id=%s",
                         (status, reason, receipt_id))
        if receipts and fail_before_commit:
            raise RuntimeError("injected failure before commit")
    return len(receipts)

def drain():
    total = 0
    while True:
        count = process_once()
        total += count
        if count == 0:
            return total

def batch():
    # One SQL definition of daily aggregation; batch materializes that view.
    with db() as conn:
        conn.execute("SELECT pg_advisory_xact_lock(180026)")
        count = conn.execute("""
          INSERT INTO daily_reports
          SELECT day,device_id,event_count,temperature_sum,temperature_avg,
                 temperature_min,temperature_max,clock_timestamp() FROM live_daily
          ON CONFLICT(day,device_id) DO UPDATE SET
           event_count=excluded.event_count, temperature_sum=excluded.temperature_sum,
           temperature_avg=excluded.temperature_avg,
           temperature_min=excluded.temperature_min,
           temperature_max=excluded.temperature_max,rebuilt_at=excluded.rebuilt_at
        """).rowcount
    return count

def snapshot(device):
    with db() as conn:
        return conn.execute("SELECT day::text,event_count,temperature_sum "
                            "FROM live_daily WHERE device_id=%s ORDER BY day",
                            (device,)).fetchall()

def verify():
    # Run with background worker STOPPED; no TRUNCATE or deletion of old runs.
    device = "test-" + uuid.uuid4().hex[:10]
    def event(key, stamp, value):
        return dict(event_id=device + "-" + key, device_id=device,
                    event_time=stamp, temperature=value)
    a = event("a", "2026-11-24T10:00:00Z", 20)
    b = event("b", "2026-11-24T11:00:00Z", 24)
    c = event("c", "2026-11-25T00:05:00Z", 30)
    for payload in (c, b, a, a):
        receive(payload)
    drain()
    expected = [("2026-11-24", 2, Decimal(44)), ("2026-11-25", 1, Decimal(30))]
    assert snapshot(device) == expected, "order/deduplication mismatch"
    batch()
    # Late event for the previous day, delivered after initial batch.
    late = event("late", "2026-11-24T09:00:00Z", 16)
    receive(late)
    drain()
    expected[0] = ("2026-11-24", 3, Decimal(60))
    assert snapshot(device) == expected, "late event lost"
    batch()
    with db() as conn:
        reports = conn.execute("SELECT day::text,event_count,temperature_sum "
                               "FROM daily_reports WHERE device_id=%s ORDER BY day",
                               (device,)).fetchall()
    assert reports == expected, "late event absent from corrected batch"
    batch()
    with db() as conn:
        rebuilt = conn.execute("SELECT day::text,event_count,temperature_sum "
                               "FROM daily_reports WHERE device_id=%s ORDER BY day",
                               (device,)).fetchall()
    assert rebuilt == expected, "repeat batch changed the report"
    # Retry of an old duplicate and a conflicting payload are both handled.
    receive(a)
    receive(dict(a, temperature=99))
    receive(dict(a, event_id=device + "-invalid", temperature="broken"))
    drain()
    assert snapshot(device) == expected, "duplicate/conflict/invalid changed results"
    # Simulated failure rolls back INSERT and receipt acknowledgement together.
    receipt = receive(event("recovery", "2026-11-25T01:00:00Z", 10))
    try:
        process_once(fail_before_commit=True)
    except RuntimeError:
        pass
    else:
        raise AssertionError("failure injection did not execute")
    with db() as conn:
        assert conn.execute("SELECT status FROM inbox WHERE receipt_id=%s",
                            (receipt,)).fetchone()[0] == "pending"
    assert snapshot(device) == expected, "uncommitted event became visible"
    drain()
    expected[1] = ("2026-11-25", 2, Decimal(40))
    assert snapshot(device) == expected, "recovery mismatch"
    batch()
    with db() as conn:
        statuses = dict(conn.execute(
            "SELECT status,count(*) FROM inbox WHERE payload->>'device_id'=%s "
            "GROUP BY status", (device,)).fetchall())
        reports = conn.execute("SELECT day::text,event_count,temperature_sum "
                               "FROM daily_reports WHERE device_id=%s ORDER BY day",
                               (device,)).fetchall()
    assert reports == expected, "final batch mismatch"
    assert statuses == {"processed": 5, "duplicate": 2, "invalid": 1, "conflict": 1}
    print(json.dumps(dict(result="PASS", device_id=device,
          checks=["out_of_order", "duplicate_before_and_after",
                  "late_event", "daily_rebuild", "invalid_quarantine",
                  "conflicting_id_quarantine", "rollback_and_retry"],
          receipt_statuses=statuses, daily_rows=reports),
          default=str, ensure_ascii=False))

def worker():
    print("Microbatch worker started; poll=0.5s, max batch=100", flush=True)
    while True:
        try:
            processed = process_once()
            if processed:
                print(json.dumps({"processed_receipts": processed}), flush=True)
        except psycopg.Error as error:
            print("Database retry: " + type(error).__name__, flush=True)
        time.sleep(0.5)

if __name__ == "__main__":
    commands = {"worker": worker, "verify": verify, "batch": batch, "drain": drain}
    command = sys.argv[1] if len(sys.argv) > 1 else "worker"
    if command not in commands:
        raise SystemExit("Use: worker | verify | batch | drain")
    result = commands[command]()
    if result is not None:
        print(result)
