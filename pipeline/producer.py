import argparse
import json
import math
import random
import time
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

from pipeline.settings import kafka_address, topic_name, window_settings


START = 1_767_225_600
SENSORS = 6


def generate(count, seed, late_share, malformed_share, window, allowance):
    if count < 1 or not all(0 <= rate <= 1 for rate in (late_share, malformed_share)):
        raise ValueError("count must be positive and shares must be between 0 and 1")
    rng = random.Random(seed)
    namespace = uuid5(NAMESPACE_URL, f"sensor-simulator/{count}/{seed}/{late_share}/{malformed_share}/{window}/{allowance}")
    far_delay = window + allowance + 4
    # Keep intervening readings intact so every delayed reading has a later
    # timestamp from its own sensor ahead of it in the replay.
    slots = [i for i in range(count) if (i // SENSORS) % 3 == 0]
    delay_slots = [i for i in slots if i + far_delay * SENSORS < count]
    late_count = math.ceil(count * late_share)
    malformed_count = math.ceil(count * malformed_share)
    if late_count > len(delay_slots) or late_count + malformed_count > len(slots):
        raise ValueError("too many faults for this replay length; increase the count or lower the shares")
    selected = rng.sample(delay_slots, late_count)
    far = set(selected[: (late_count + 1) // 2])
    near = set(selected) - far
    malformed = set(rng.sample([i for i in slots if i not in far and i not in near], malformed_count))
    rows = []
    for i in range(count):
        timestamp = START + i // SENSORS
        entity = f"sensor-{i % SENSORS + 1}"
        event = {
            "event_id": str(uuid5(namespace, str(i))),
            "entity_id": entity,
            "event_ts": timestamp,
            "value": round(rng.uniform(18, 33), 3),
        }
        payload = '{"broken":' if i in malformed else json.dumps(event, separators=(",", ":"))
        delay = far_delay if i in far else 2 if i in near else 0
        rows.append((timestamp + delay, i, entity, payload))
    for send_at, _, key, payload in sorted(rows):
        yield {"send_at": send_at, "key": key, "payload": payload}


def save_replay(path, args):
    path.parent.mkdir(parents=True, exist_ok=True)
    window, allowance = window_settings()
    temporary = path.with_suffix(".tmp")
    with temporary.open("w", encoding="utf-8") as target:
        for row in generate(args.count, args.seed, args.late_share, args.malformed_share, window, allowance):
            target.write(json.dumps(row, separators=(",", ":")) + "\n")
    temporary.replace(path)


def replay(path, speed):
    from confluent_kafka import Producer

    producer = Producer({"bootstrap.servers": kafka_address(), "enable.idempotence": True,
                         "message.timeout.ms": 30_000})
    errors = []
    topic = topic_name()
    started = time.monotonic()
    first_send = None
    count = 0

    def delivered(error, _):
        if error:
            errors.append(error)

    with path.open(encoding="utf-8") as source:
        for line in source:
            row = json.loads(line)
            if first_send is None:
                first_send = row["send_at"]
            if speed:
                wait = (row["send_at"] - first_send) / speed - (time.monotonic() - started)
                if wait > 0:
                    time.sleep(wait)
            while True:
                try:
                    producer.produce(topic, key=row["key"].encode(), value=row["payload"].encode(),
                                     on_delivery=delivered)
                    break
                except BufferError:
                    producer.poll(0.1)
            producer.poll(0)
            count += 1
    remaining = producer.flush(35)
    if remaining or errors:
        raise RuntimeError(f"Kafka delivery failed: {remaining} pending, {errors[:3]}")
    print(f"Published {count} records from {path}", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--file", type=Path, default=Path("data/replay.jsonl"))
    parser.add_argument("--count", type=int, default=2400)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--late-share", type=float, default=0.10)
    parser.add_argument("--malformed-share", type=float, default=0.01)
    parser.add_argument("--speed", type=float, default=60, help="event seconds per real second; 0 removes pacing")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--replay-only", action="store_true")
    mode.add_argument("--generate-only", action="store_true")
    args = parser.parse_args()
    if not math.isfinite(args.speed) or args.speed < 0:
        parser.error("--speed must be finite and non-negative")
    if not args.replay_only:
        save_replay(args.file, args)
    if not args.generate_only:
        replay(args.file, args.speed)


if __name__ == "__main__":
    main()
