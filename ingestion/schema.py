
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any
import math


@dataclass
class RetrievedDocument:
    """A document returned by a retrieval system."""

    doc_id: str
    text: str
    score: float | None = None
    rank: int | None = None
    relevance: float | None = None

    def __post_init__(self):
        if not self.doc_id:
            raise ValueError("doc_id cannot be empty")

        if not self.text:
            raise ValueError("Document text cannot be empty")

        if self.rank is not None and self.rank < 1:
            raise ValueError("Document rank must be >= 1")

        for name in ("score", "relevance"):
            value = getattr(self, name)

            if value is not None and not math.isfinite(value):
                raise ValueError(f"{name} must be finite")


@dataclass
class QueryEvent:
    """Canonical representation of one query event."""

    event_id: str
    timestamp: datetime
    query: str
    source: str

    response: str | None = None
    retrieved_documents: list[RetrievedDocument] = field(
        default_factory=list
    )

    latency_ms: float | None = None
    status: str | None = None
    feedback: float | None = None
    reference_answer: str | None = None

    metadata: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        if not self.event_id:
            raise ValueError("event_id cannot be empty")

        if not self.query or not self.query.strip():
            raise ValueError("query cannot be empty")

        if not self.source:
            raise ValueError("source cannot be empty")

        if self.timestamp.tzinfo is None:
            raise ValueError(
                "timestamp must be timezone-aware"
            )

        # Store all timestamps in UTC.
        self.timestamp = self.timestamp.astimezone(timezone.utc)

        if self.latency_ms is not None:
            if (
                not math.isfinite(self.latency_ms)
                or self.latency_ms < 0
            ):
                raise ValueError(
                    "latency_ms must be finite and non-negative"
                )

        if self.feedback is not None:
            if not math.isfinite(self.feedback):
                raise ValueError("feedback must be finite")

    def to_dict(self) -> dict[str, Any]:
        """Convert event into a JSON-serializable dictionary."""

        return {
            "event_id": self.event_id,
            "timestamp": self.timestamp.isoformat(),
            "query": self.query,
            "source": self.source,
            "response": self.response,
            "retrieved_documents": [
                asdict(document)
                for document in self.retrieved_documents
            ],
            "latency_ms": self.latency_ms,
            "status": self.status,
            "feedback": self.feedback,
            "reference_answer": self.reference_answer,
            "metadata": self.metadata,
        }
