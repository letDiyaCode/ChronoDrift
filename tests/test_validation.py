import pytest
from datetime import datetime, timezone

from ingestion.schema import QueryEvent
from ingestion.validator import (
    ValidationConfig,
    validate_events,
)


def make_event(
    event_id="event-001",
    feedback=1.0,
    latency_ms=120.0,
):
    return QueryEvent(
        event_id=event_id,
        timestamp=datetime.now(timezone.utc),
        query="What is machine learning?",
        source="test_dataset",
        feedback=feedback,
        latency_ms=latency_ms,
    )


def test_valid_events():
    events = [
        make_event("event-001"),
        make_event("event-002"),
    ]

    report = validate_events(events)

    assert report.is_valid
    assert report.total_events == 2
    assert report.unique_event_ids == 2
    assert len(report.errors) == 0


def test_duplicate_event_ids():
    event = make_event()

    report = validate_events([event, event])

    assert not report.is_valid
    assert report.duplicate_event_ids == ["event-001"]


def test_negative_latency_rejected_by_schema():
    with pytest.raises(
        ValueError,
        match="latency_ms must be finite and non-negative",
    ):
        make_event(latency_ms=-10)


def test_feedback_range_validation():
    event = make_event(feedback=6)

    config = ValidationConfig(
        feedback_min=1,
        feedback_max=5,
    )

    report = validate_events([event], config)

    assert not report.is_valid
    assert any(
        issue.field == "feedback"
        for issue in report.errors
    )


def test_allowed_status_validation():
    event = make_event()
    event.status = "unexpected_status"

    config = ValidationConfig(
        allowed_statuses={"success", "error"},
    )

    report = validate_events([event], config)

    assert not report.is_valid
    assert any(
        issue.field == "status"
        for issue in report.errors
    )


def test_empty_input():
    report = validate_events([])

    assert report.is_valid
    assert report.total_events == 0
    assert report.earliest_timestamp is None
    assert report.latest_timestamp is None


def test_non_query_event():
    report = validate_events([{"query": "hello"}])

    assert not report.is_valid
    assert report.total_events == 1
