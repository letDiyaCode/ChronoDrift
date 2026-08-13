
import csv
import json

from datetime import datetime, timezone

from ingestion.csv_adapter import CSVAdapter
from ingestion.validator import validate_events
from storage.database import ChronoDriftDB


def create_sample_csv(path):
    documents = [
        {
            "doc_id": "doc-1",
            "text": "Example retrieved passage",
            "score": 0.92,
            "rank": 1,
            "relevance": 1.0,
        }
    ]

    rows = [
        {
            "event_id": "event-001",
            "timestamp": "2026-08-12T10:35:00+05:30",
            "query": "What is machine learning?",
            "response": "Machine learning is a branch of AI.",
            "latency_ms": "1250.5",
            "status": "success",
            "feedback": "1",
            "reference_answer": "A branch of artificial intelligence.",
            "retrieved_documents": json.dumps(documents),
            "custom_field": "preserved metadata",
        }
    ]

    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=rows[0].keys(),
        )
        writer.writeheader()
        writer.writerows(rows)


def test_csv_adapter_loads_events(tmp_path):
    csv_path = tmp_path / "sample.csv"
    create_sample_csv(csv_path)

    adapter = CSVAdapter(
        file_path=csv_path,
        source="test_dataset",
    )

    events = list(adapter.load())

    assert len(events) == 1

    event = events[0]

    assert event.event_id == "event-001"
    assert event.query == "What is machine learning?"
    assert event.source == "test_dataset"

    assert event.timestamp == datetime(
        2026, 8, 12, 5, 5,
        tzinfo=timezone.utc,
    )

    assert event.latency_ms == 1250.5
    assert event.status == "success"

    assert len(event.retrieved_documents) == 1
    assert event.retrieved_documents[0].doc_id == "doc-1"

    assert event.metadata["custom_field"] == "preserved metadata"


def test_validator_detects_duplicates(tmp_path):
    csv_path = tmp_path / "sample.csv"
    create_sample_csv(csv_path)

    adapter = CSVAdapter(
        file_path=csv_path,
        source="test_dataset",
    )

    events = list(adapter.load())

    duplicated_events = events + events

    report = validate_events(duplicated_events)

    assert report.total_events == 2
    assert report.unique_event_ids == 1
    assert len(report.duplicate_event_ids) == 1
    assert not report.is_valid


def test_duckdb_storage_and_idempotency(tmp_path):
    csv_path = tmp_path / "sample.csv"
    create_sample_csv(csv_path)

    adapter = CSVAdapter(
        file_path=csv_path,
        source="test_dataset",
    )

    events = list(adapter.load())

    database_path = tmp_path / "test.duckdb"

    with ChronoDriftDB(database_path) as database:
        database.initialize()

        inserted = database.insert_events(events)

        assert inserted == 1
        assert database.count_events() == 1

        # Re-inserting the same event must not duplicate it.
        inserted_again = database.insert_events(events)

        assert inserted_again == 0
        assert database.count_events() == 1
