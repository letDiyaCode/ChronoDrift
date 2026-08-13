
import math

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Iterable

from ingestion.schema import QueryEvent


@dataclass(frozen=True)
class ValidationConfig:
    """Optional validation rules for different data sources."""

    feedback_min: float | None = None
    feedback_max: float | None = None
    allowed_statuses: set[str] | None = None


@dataclass
class ValidationIssue:
    """A single validation problem."""

    event_id: str | None
    field: str
    message: str
    severity: str = "error"


@dataclass
class ValidationReport:
    total_events: int
    unique_event_ids: int
    duplicate_event_ids: list[str]
    sources: list[str]
    earliest_timestamp: datetime | None
    latest_timestamp: datetime | None
    issues: list[ValidationIssue] = field(default_factory=list)

    @property
    def errors(self) -> list[ValidationIssue]:
        return [
            issue for issue in self.issues
            if issue.severity == "error"
        ]

    @property
    def warnings(self) -> list[ValidationIssue]:
        return [
            issue for issue in self.issues
            if issue.severity == "warning"
        ]

    @property
    def is_valid(self) -> bool:
        return len(self.errors) == 0


def validate_events(
    events: Iterable[QueryEvent],
    config: ValidationConfig | None = None,
) -> ValidationReport:
    """
    Validate a collection of canonical query events.

    Checks:
    - Duplicate event IDs
    - Required event fields
    - Timestamp validity
    - Numeric metric validity
    - Retrieved document validity
    - Optional source-specific rules
    """

    config = config or ValidationConfig()

    seen_ids = set()
    duplicates = set()
    sources = set()
    timestamps = []
    issues = []
    total_events = 0

    def add_issue(event_id, field, message):
        issues.append(
            ValidationIssue(
                event_id=event_id,
                field=field,
                message=message,
            )
        )

    for event in events:
        total_events += 1

        if not isinstance(event, QueryEvent):
            add_issue(
                None,
                "event",
                "Object is not a QueryEvent instance",
            )
            continue

        event_id = event.event_id

        # Event ID validation
        if not isinstance(event_id, str) or not event_id.strip():
            add_issue(
                None,
                "event_id",
                "Event ID must be a non-empty string",
            )
        elif event_id in seen_ids:
            duplicates.add(event_id)
            add_issue(
                event_id,
                "event_id",
                "Duplicate event ID",
            )
        else:
            seen_ids.add(event_id)

        # Required fields
        if not isinstance(event.query, str) or not event.query.strip():
            add_issue(event_id, "query", "Query cannot be empty")

        if not isinstance(event.source, str) or not event.source.strip():
            add_issue(event_id, "source", "Source cannot be empty")
        else:
            sources.add(event.source)

        # Timestamp validation
        timestamp = event.timestamp

        if not isinstance(timestamp, datetime):
            add_issue(
                event_id,
                "timestamp",
                "Timestamp must be a datetime object",
            )
        elif (
            timestamp.tzinfo is None
            or timestamp.utcoffset() is None
        ):
            add_issue(
                event_id,
                "timestamp",
                "Timestamp must be timezone-aware",
            )
        else:
            timestamps.append(
                timestamp.astimezone(timezone.utc)
            )

        # Numeric metric validation
        for field_name in ("latency_ms", "feedback"):
            value = getattr(event, field_name)

            if value is None:
                continue

            if not isinstance(value, (int, float)) or not math.isfinite(value):
                add_issue(
                    event_id,
                    field_name,
                    f"{field_name} must be a finite number",
                )
            elif field_name == "latency_ms" and value < 0:
                add_issue(
                    event_id,
                    field_name,
                    "Latency cannot be negative",
                )

        # Optional feedback range
        feedback = event.feedback

        if (
            feedback is not None
            and isinstance(feedback, (int, float))
            and math.isfinite(feedback)
        ):
            if (
                config.feedback_min is not None
                and feedback < config.feedback_min
            ):
                add_issue(
                    event_id,
                    "feedback",
                    "Feedback is below the configured minimum",
                )

            if (
                config.feedback_max is not None
                and feedback > config.feedback_max
            ):
                add_issue(
                    event_id,
                    "feedback",
                    "Feedback exceeds the configured maximum",
                )

        # Optional status validation
        if (
            config.allowed_statuses is not None
            and event.status is not None
            and event.status not in config.allowed_statuses
        ):
            add_issue(
                event_id,
                "status",
                f"Unexpected status: {event.status}",
            )

        # Retrieved document validation
        if not isinstance(event.retrieved_documents, list):
            add_issue(
                event_id,
                "retrieved_documents",
                "Retrieved documents must be a list",
            )
        else:
            for index, document in enumerate(event.retrieved_documents):
                prefix = f"retrieved_documents[{index}]"

                if not document.doc_id:
                    add_issue(
                        event_id,
                        prefix,
                        "Document ID cannot be empty",
                    )

                if not document.text:
                    add_issue(
                        event_id,
                        prefix,
                        "Document text cannot be empty",
                    )

                if document.rank is not None:
                    if (
                        not isinstance(document.rank, int)
                        or document.rank < 1
                    ):
                        add_issue(
                            event_id,
                            f"{prefix}.rank",
                            "Document rank must be an integer >= 1",
                        )

                for metric in ("score", "relevance"):
                    value = getattr(document, metric)

                    if value is not None and (
                        not isinstance(value, (int, float))
                        or not math.isfinite(value)
                    ):
                        add_issue(
                            event_id,
                            f"{prefix}.{metric}",
                            f"{metric} must be a finite number",
                        )

    return ValidationReport(
        total_events=total_events,
        unique_event_ids=len(seen_ids),
        duplicate_event_ids=sorted(duplicates),
        sources=sorted(sources),
        earliest_timestamp=min(timestamps) if timestamps else None,
        latest_timestamp=max(timestamps) if timestamps else None,
        issues=issues,
    )
