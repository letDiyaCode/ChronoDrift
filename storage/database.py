
import json
from pathlib import Path

import duckdb

from ingestion.schema import QueryEvent


class ChronoDriftDB:
    """DuckDB storage layer for ChronoDrift events."""

    def __init__(self, database_path: str | Path):
        self.database_path = str(database_path)
        self.connection = duckdb.connect(
            self.database_path
        )

    def initialize(self):
        schema_path = (
            Path(__file__).parent / "schema.sql"
        )

        schema_sql = schema_path.read_text(
            encoding="utf-8"
        )

        self.connection.execute(schema_sql)

    def insert_events(
        self,
        events: list[QueryEvent],
    ) -> int:

        records = []

        for event in events:
            records.append(
                (
                    event.event_id,
                    event.timestamp,
                    event.query,
                    event.source,
                    event.response,
                    json.dumps([
                        document.__dict__
                        for document in event.retrieved_documents
                    ]),
                    event.latency_ms,
                    event.status,
                    event.feedback,
                    event.reference_answer,
                    json.dumps(event.metadata),
                )
            )

        if not records:
            return 0

        before = self.count_events()

        self.connection.executemany(
            """
            INSERT INTO query_events (
                event_id,
                timestamp,
                query,
                source,
                response,
                retrieved_documents,
                latency_ms,
                status,
                feedback,
                reference_answer,
                metadata
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (event_id) DO NOTHING
            """,
            records,
        )

        after = self.count_events()

        return after - before

    def count_events(self) -> int:
        result = self.connection.execute(
            "SELECT COUNT(*) FROM query_events"
        ).fetchone()

        return result[0]

    def close(self):
        self.connection.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()
