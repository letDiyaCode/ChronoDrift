
from dataclasses import dataclass
from datetime import datetime

from ingestion.schema import QueryEvent


@dataclass
class ValidationReport:
    total_events: int
    unique_event_ids: int
    duplicate_event_ids: list[str]
    sources: list[str]
    earliest_timestamp: datetime | None
    latest_timestamp: datetime | None

    @property
    def is_valid(self) -> bool:
        return len(self.duplicate_event_ids) == 0


def validate_events(
    events: list[QueryEvent],
) -> ValidationReport:

    seen_ids = set()
    duplicates = set()
    sources = set()
    timestamps = []

    for event in events:
        if event.event_id in seen_ids:
            duplicates.add(event.event_id)

        seen_ids.add(event.event_id)
        sources.add(event.source)
        timestamps.append(event.timestamp)

    return ValidationReport(
        total_events=len(events),
        unique_event_ids=len(seen_ids),
        duplicate_event_ids=sorted(duplicates),
        sources=sorted(sources),
        earliest_timestamp=min(timestamps) if timestamps else None,
        latest_timestamp=max(timestamps) if timestamps else None,
    )
