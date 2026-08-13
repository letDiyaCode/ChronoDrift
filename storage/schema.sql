
CREATE TABLE IF NOT EXISTS query_events (
    event_id VARCHAR PRIMARY KEY,

    timestamp TIMESTAMPTZ NOT NULL,

    query TEXT NOT NULL,
    source VARCHAR NOT NULL,

    response TEXT,

    retrieved_documents JSON,

    latency_ms DOUBLE,
    status VARCHAR,
    feedback DOUBLE,

    reference_answer TEXT,

    metadata JSON,

    ingested_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_query_events_timestamp
ON query_events(timestamp);

CREATE INDEX IF NOT EXISTS idx_query_events_source
ON query_events(source);
