import argparse
import json
import math
from decimal import Decimal
from pathlib import Path

import pandas as pd
import psycopg

from pipeline.settings import database_options, topic_name, window_settings


def expected_results(paths, window, allowance):
    valid = []
    malformed = 0
    total = 0
    # Replay files only contain well-formed simulated readings and injected
    # broken JSON. Deliberately avoid importing consumer validation/windowing.
    for path in paths:
        with path.open(encoding="utf-8") as source:
            for line in source:
                total += 1
                try:
                    valid.append(json.loads(json.loads(line)["payload"], parse_float=Decimal))
                except json.JSONDecodeError:
                    malformed += 1

    frame = pd.DataFrame(valid, columns=["event_id", "entity_id", "event_ts", "value"])
    if frame.empty:
        return {}, set(), malformed, total
    frame = frame.drop_duplicates(subset="event_id").copy()
    frame["window_start"] = frame["event_ts"] // window * window
    max_seen = frame.groupby("entity_id")["event_ts"].cummax()
    rejected = max_seen >= frame["window_start"] + window + allowance
    counts = frame[~rejected].groupby(["entity_id", "window_start"])["value"].agg(["count", "sum"])
    windows = {(entity, start): (count, value_sum) for (entity, start), count, value_sum
               in counts.itertuples(name=None)}
    return windows, set(frame.loc[rejected, "event_id"]), malformed, total


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("files", nargs="*", type=Path, default=[Path("data/replay.jsonl")])
    args = parser.parse_args()
    window, allowance = window_settings()
    expected, late, malformed, total = expected_results(args.files, window, allowance)
    with psycopg.connect(**database_options()) as db:
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        actual = {(entity, start): (count, value_sum, average) for entity, start, count, value_sum, average
                  in db.execute("SELECT entity_id, window_start, event_count, value_sum, average_value FROM window_results")}
        actual_late = {event_id for event_id, in db.execute("SELECT event_id FROM late_events")}
        dead, = db.execute("SELECT count(*) FROM dead_letters").fetchone()
        count, seconds = db.execute(
            """SELECT count(*), EXTRACT(EPOCH FROM max(processed_at) - min(processed_at))
               FROM processed_messages WHERE topic = %s""", (topic_name(),),
        ).fetchone()
    mismatches = set(expected) ^ set(actual)
    for key in expected.keys() & actual.keys():
        n, value_sum = expected[key]
        actual_count, actual_sum, average = actual[key]
        if (n, value_sum) != (actual_count, actual_sum) or not math.isclose(average, value_sum / int(n)):
            mismatches.add(key)
    if mismatches or actual_late != late or dead != malformed or count != total:
        raise SystemExit(f"Verification failed: windows={sorted(mismatches)[:10]}, "
                         f"late ID differences={len(actual_late ^ late)}, "
                         f"dead letters={dead}/{malformed}, processed={count}/{total}")
    print(f"Verified {len(actual)} windows, {len(late)} late events, {dead} dead letters and {count} records.")
    if seconds and count > 1:
        print(f"Observed DB processing rate: {(count - 1) / seconds:.1f} records/s across {seconds:.3f} s.")


if __name__ == "__main__":
    main()
