import os
import signal
import time
from pathlib import Path

import psycopg
from confluent_kafka import Consumer

from pipeline.events import validate
from pipeline.settings import database_options, kafka_address, topic_name, window_settings
from pipeline.windowing import classify


HEARTBEAT = Path("/tmp/pipeline-consumer-heartbeat")


def persist(db, message, window, allowance):
    position = message.topic(), message.partition(), message.offset()
    key, payload = message.key(), message.value()
    with db.transaction():
        receipt = db.execute(
            """INSERT INTO processed_messages (topic, partition_id, kafka_offset)
               VALUES (%s, %s, %s) ON CONFLICT DO NOTHING RETURNING 1""", position,
        ).fetchone()
        if receipt is None:
            return False
        try:
            event = validate(key, payload)
        except ValueError as exc:
            db.execute(
                """INSERT INTO dead_letters (topic, partition_id, kafka_offset, message_key, payload, reason)
                   VALUES (%s, %s, %s, %s, %s, %s)""", (*position, key, payload, str(exc)),
            )
            return True

        unique = db.execute(
            "INSERT INTO seen_events VALUES (%s) ON CONFLICT DO NOTHING RETURNING 1", (event.event_id,),
        ).fetchone()
        if unique is None:
            return True

        max_seen, = db.execute(
            """INSERT INTO entity_progress (entity_id, max_seen) VALUES (%s, %s)
               ON CONFLICT (entity_id) DO UPDATE
               SET max_seen = GREATEST(entity_progress.max_seen, EXCLUDED.max_seen)
               RETURNING max_seen""", (event.entity_id, event.event_ts),
        ).fetchone()
        start, late = classify(event.event_ts, max_seen, window, allowance)
        if late:
            db.execute(
                """INSERT INTO late_events (event_id, entity_id, event_ts, window_start, watermark, value)
                   VALUES (%s, %s, %s, %s, %s, %s)""",
                (event.event_id, event.entity_id, event.event_ts, start, max_seen - allowance, event.value),
            )
        else:
            db.execute(
                """INSERT INTO window_results (entity_id, window_start, window_end, event_count, value_sum)
                   VALUES (%s, %s, %s, 1, %s)
                   ON CONFLICT (entity_id, window_start) DO UPDATE SET
                   event_count = window_results.event_count + EXCLUDED.event_count,
                   value_sum = window_results.value_sum + EXCLUDED.value_sum""",
                (event.entity_id, start, start + window, event.value),
            )
        return True


def main():
    window, allowance = window_settings()
    consumer = Consumer({
        "bootstrap.servers": kafka_address(),
        "group.id": "sensor-postgres",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    running = True
    crash = os.getenv("CRASH_AFTER_DB_COMMIT") == "1"

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        with psycopg.connect(**database_options(), autocommit=True) as db:
            db.execute("INSERT INTO pipeline_settings VALUES (TRUE, %s, %s) ON CONFLICT DO NOTHING",
                       (window, allowance))
            saved = db.execute("SELECT window_seconds, allowance_seconds FROM pipeline_settings").fetchone()
            if saved != (window, allowance):
                raise RuntimeError(f"database uses window settings {saved}, requested {(window, allowance)}")
            consumer.subscribe([topic_name()])
            heartbeat_at = 0
            while running:
                message = consumer.poll(1)
                now = time.monotonic()
                if now - heartbeat_at >= 2:
                    HEARTBEAT.touch()
                    heartbeat_at = now
                if message is None:
                    continue
                if message.error():
                    raise RuntimeError(message.error())
                written = persist(db, message, window, allowance)
                if crash and written:
                    print("Simulated crash after PostgreSQL commit and before Kafka commit", flush=True)
                    os._exit(99)
                for offset in consumer.commit(message=message, asynchronous=False):
                    if offset.error:
                        raise RuntimeError(offset.error)
    finally:
        HEARTBEAT.unlink(missing_ok=True)
        consumer.close()


if __name__ == "__main__":
    main()
