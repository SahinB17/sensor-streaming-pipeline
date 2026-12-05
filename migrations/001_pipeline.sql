CREATE TABLE pipeline_settings (
    singleton boolean PRIMARY KEY CHECK (singleton),
    window_seconds integer NOT NULL,
    allowance_seconds integer NOT NULL
);

CREATE TABLE processed_messages (
    topic text NOT NULL,
    partition_id integer NOT NULL,
    kafka_offset bigint NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (topic, partition_id, kafka_offset)
);

CREATE TABLE seen_events (
    event_id text PRIMARY KEY
);

CREATE TABLE entity_progress (
    entity_id text PRIMARY KEY,
    max_seen bigint NOT NULL
);

CREATE TABLE window_results (
    entity_id text NOT NULL,
    window_start bigint NOT NULL,
    window_end bigint NOT NULL,
    event_count bigint NOT NULL,
    value_sum numeric NOT NULL,
    average_value numeric GENERATED ALWAYS AS (value_sum / event_count) STORED,
    PRIMARY KEY (entity_id, window_start)
);

CREATE TABLE late_events (
    event_id text PRIMARY KEY REFERENCES seen_events,
    entity_id text NOT NULL,
    event_ts bigint NOT NULL,
    window_start bigint NOT NULL,
    watermark bigint NOT NULL,
    value numeric NOT NULL
);

CREATE TABLE dead_letters (
    topic text NOT NULL,
    partition_id integer NOT NULL,
    kafka_offset bigint NOT NULL,
    message_key bytea,
    payload bytea,
    reason text NOT NULL,
    PRIMARY KEY (topic, partition_id, kafka_offset),
    FOREIGN KEY (topic, partition_id, kafka_offset) REFERENCES processed_messages
);
