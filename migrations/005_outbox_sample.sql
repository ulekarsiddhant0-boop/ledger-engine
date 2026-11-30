CREATE TABLE outbox_sample_counts (
    consumer text NOT NULL CHECK (consumer <> ''),
    event_type text NOT NULL CHECK (event_type <> ''),
    event_count bigint NOT NULL CHECK (event_count > 0),
    PRIMARY KEY (consumer, event_type)
);
