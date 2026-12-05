# Sensor Event Streaming Pipeline

**Student** Sahin Bedelov · **ID** M2026200725

A Python simulator generates temperature readings from six sensors, saves them to a JSONL file, and replays them into Apache Kafka. The consumer validates the events, computes counts and average temperatures in time windows for each sensor, and stores the results in PostgreSQL.

```mermaid
flowchart LR
    A[Sensor simulator] --> B[JSONL replay file]
    B --> C[Kafka]
    C --> D[Python consumer]
    D --> E[PostgreSQL]
    B --> F[Pandas verification]
    E --> F
```

## Run the pipeline

Install Docker and Docker Compose. Copy `.env.example` to `.env` and set `POSTGRES_USER`, a local `POSTGRES_PASSWORD`, and `STUDENT_ID`. The student ID can include the `M` prefix. Git ignores `.env`. If `STUDENT_ID` is empty, the pipeline uses `STUDENT_MOD` for the demo.

```sh
docker compose up
```

The producer sends 2,400 messages by default and exits. Kafka, PostgreSQL, and the consumer keep running and have health checks. The setup service creates a Kafka topic with three partitions. Kafka and PostgreSQL store their data in separate named volumes.

After the producer exits and the consumer finishes processing the messages, open a second terminal to verify the results and run the unit tests.

```sh
docker compose run --rm --no-deps producer python -m pipeline.verify
python -m pip install -r requirements-dev.txt
python -m pytest -q
```

The verifier reads the replay files in the order they were published and uses Pandas to compute the expected window counts and totals independently. It checks those results against PostgreSQL, along with the averages, late event IDs, and dead letter count. On a fresh database, list each file once per replay. If you publish the same file twice, pass its path twice to the verifier. The script exits with a nonzero status if any results differ.

## Event source and replay

| Field | Description |
|---|---|
| `event_id` | Unique identifier generated from the simulation settings and the reading's sequence number |
| `event_ts` | Time of the reading in Unix seconds (UTC) |
| `entity_id` | Sensor identifier, also used as the Kafka message key |
| `value` | Temperature in degrees Celsius |

Each payload must be a UTF-8 encoded JSON object. Identifiers must contain 1 to 100 characters drawn from ASCII letters, digits, `_`, `.`, `:`, and `-`. The Kafka key must match `entity_id`. The timestamp must be a whole number between 0 and 4,102,444,800. The value must be a finite JSON number between −1,000,000 and 1,000,000 with up to six decimal places.

Each line of `data/replay.jsonl` contains `send_at`, `key`, and the raw `payload` sent to Kafka. The same seed and generation settings reproduce the same file. By default, 10% of messages arrive out of event time order. Half arrive within the allowed lateness and half arrive after their windows have closed. Another 1% of messages contain malformed JSON.

```sh
docker compose run --rm --no-deps producer python -m pipeline.producer --replay-only --speed 60
```

`--speed 60` replays one minute of event time per real second. `--speed 0` publishes without pacing. Use `--seed`, `--count`, `--late-share`, and `--malformed-share` to control data generation. Use `--generate-only` to write a replay file without publishing it.

## Time windows and database

| Student ID mod 3 | Window size | Allowed lateness |
|---|---:|---:|
| 0 | 30 s | 10 s |
| 1 | 60 s | 30 s |
| 2 | 120 s | 60 s |

The numeric part of this project's student ID, `2026200725`, leaves a remainder of 2. The pipeline uses 120-second windows and allows 60 seconds of lateness.

PostgreSQL records the window settings on first use. To run with different settings, choose a new Compose project name, for example `docker compose -p sensor-final up`. This gives the new project its own volumes. Compose projects share the local `data/` directory, so pass a different `--file` path for each concurrent run.

| Table | Contents |
|---|---|
| `window_results` | Event count, total, and average calculated by PostgreSQL for each sensor and window |
| `entity_progress` | Latest event timestamp observed for each sensor |
| `late_events` | Valid events that arrive after their windows close |
| `dead_letters` | Raw bytes, Kafka position, and rejection reason for invalid messages |
| `processed_messages` | Kafka topic, partition, and offset saved in the same transaction as the processing result |
| `seen_events` | Event IDs used to recognize readings republished at different Kafka offsets |
| `pipeline_settings` | Window size and allowed lateness associated with the database |

Kafka can deliver a message again. The consumer commits the Kafka offset after the PostgreSQL transaction succeeds. A repeated Kafka position or event ID leaves the window count unchanged. Invalid messages are recorded by Kafka position. See the [design document](DESIGN.md) for the partitioning, watermark, and delivery decisions.

## Test recovery after a crash

Use a fresh Compose project name so the test starts with an empty database and no committed Kafka offsets.

```sh
docker compose -p p2crash up -d --wait consumer
docker compose -p p2crash stop consumer
docker compose -p p2crash run --rm --no-deps producer python -m pipeline.producer --file data/crash.jsonl --speed 0
docker compose -p p2crash run --rm --no-deps -e CRASH_AFTER_DB_COMMIT=1 consumer
docker compose -p p2crash start consumer
docker compose -p p2crash run --rm --no-deps producer python -m pipeline.verify data/crash.jsonl
```

The fourth command exits with code 99 after the database commit and before the Kafka offset commit. Kafka may wait for the previous consumer session to expire. Run the verifier once the restarted consumer has caught up.

In a local run with 30-second windows and 10 seconds of allowed lateness, verification passed for 84 windows, 120 late events, 24 dead letters, and 2,400 Kafka records after the restart. Replaying the same file again left the window results unchanged. The consumer also processed a valid reading that followed a burst of 50 malformed messages.

## Throughput

```sh
docker compose -p p2bench up -d --wait consumer
docker compose -p p2bench run --rm --no-deps producer python -m pipeline.producer --file data/bench.jsonl --count 12000 --speed 0
docker compose -p p2bench run --rm --no-deps producer python -m pipeline.verify data/bench.jsonl
```

The benchmark uses a fresh Compose project and publishes without pacing. Once all messages are processed, the verifier divides the number of intervals between messages by the time between the first and last processing records in PostgreSQL. This measures the consumer's observed throughput and excludes container startup. The consumer handles messages sequentially and waits for a PostgreSQL transaction and a synchronous Kafka offset commit for each message. These operations limit throughput.

A local Docker Desktop run with 30-second windows and 10 seconds of allowed lateness processed 12,000 messages over 99.927 seconds at **120.1 messages per second**. The verifier confirmed 402 windows, 600 late events, and 120 dead letters.

A separate run with the settings for this student ID (120-second windows and 60 seconds of allowed lateness) processed 2,400 messages over 21.057 seconds at **113.9 messages per second**. The verifier confirmed 24 windows, 120 late events, and 24 dead letters.
