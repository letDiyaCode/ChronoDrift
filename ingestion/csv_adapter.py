
import csv
import json

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Iterator
from uuid import NAMESPACE_URL, uuid5

from ingestion.base import DatasetAdapter
from ingestion.schema import QueryEvent, RetrievedDocument


@dataclass(frozen=True)
class CSVColumnMapping:
    timestamp: str = "timestamp"
    query: str = "query"

    event_id: str | None = "event_id"
    response: str | None = "response"
    latency_ms: str | None = "latency_ms"
    status: str | None = "status"
    feedback: str | None = "feedback"
    reference_answer: str | None = "reference_answer"
    retrieved_documents: str | None = "retrieved_documents"


class CSVAdapter(DatasetAdapter):
    """Convert CSV records into canonical QueryEvent objects."""

    def __init__(
        self,
        file_path: str | Path,
        source: str,
        columns: CSVColumnMapping | None = None,
        delimiter: str = ",",
    ):
        self.file_path = Path(file_path)
        self.source = source
        self.columns = columns or CSVColumnMapping()
        self.delimiter = delimiter

        if not self.file_path.exists():
            raise FileNotFoundError(self.file_path)

    @staticmethod
    def _optional_text(value: str | None) -> str | None:
        if value is None or not value.strip():
            return None
        return value.strip()

    @staticmethod
    def _optional_float(value: str | None) -> float | None:
        if value is None or not value.strip():
            return None

        return float(value)

    @staticmethod
    def _parse_timestamp(value: str) -> datetime:
        timestamp = datetime.fromisoformat(
            value.strip().replace("Z", "+00:00")
        )

        if timestamp.tzinfo is None:
            raise ValueError(
                "Timestamp must include timezone information"
            )

        return timestamp

    def _parse_documents(
        self,
        value: str | None,
    ) -> list[RetrievedDocument]:

        if value is None or not value.strip():
            return []

        records = json.loads(value)

        if not isinstance(records, list):
            raise ValueError(
                "retrieved_documents must contain a JSON list"
            )

        documents = []

        for index, record in enumerate(records, start=1):
            if not isinstance(record, dict):
                raise ValueError(
                    "Each retrieved document must be a JSON object"
                )

            documents.append(
                RetrievedDocument(
                    doc_id=str(record.get("doc_id", "")),
                    text=str(record.get("text", "")),
                    score=self._optional_float(
                        str(record["score"])
                        if record.get("score") is not None
                        else None
                    ),
                    rank=(
                        int(record["rank"])
                        if record.get("rank") is not None
                        else index
                    ),
                    relevance=self._optional_float(
                        str(record["relevance"])
                        if record.get("relevance") is not None
                        else None
                    ),
                )
            )

        return documents

    def load(self) -> Iterator[QueryEvent]:
        with self.file_path.open(
            "r",
            encoding="utf-8-sig",
            newline="",
        ) as file:

            reader = csv.DictReader(
                file,
                delimiter=self.delimiter,
            )

            if reader.fieldnames is None:
                raise ValueError("CSV file has no header")

            required = [
                self.columns.timestamp,
                self.columns.query,
            ]

            missing = [
                column
                for column in required
                if column not in reader.fieldnames
            ]

            if missing:
                raise ValueError(
                    f"Missing required CSV columns: {missing}"
                )

            known_columns = {
                value
                for value in vars(self.columns).values()
                if value is not None
            }

            for row_number, row in enumerate(reader, start=2):
                try:
                    timestamp = self._parse_timestamp(
                        row[self.columns.timestamp]
                    )

                    query = row[self.columns.query].strip()

                    event_id = self._optional_text(
                        row.get(self.columns.event_id)
                        if self.columns.event_id
                        else None
                    )

                    # Generate a stable ID when the CSV has none.
                    if event_id is None:
                        identity = (
                            f"{self.source}:"
                            f"{row_number}:"
                            f"{timestamp.isoformat()}:"
                            f"{query}"
                        )

                        event_id = str(
                            uuid5(NAMESPACE_URL, identity)
                        )

                    documents = self._parse_documents(
                        row.get(self.columns.retrieved_documents)
                        if self.columns.retrieved_documents
                        else None
                    )

                    metadata = {
                        key: value
                        for key, value in row.items()
                        if key not in known_columns
                    }

                    yield QueryEvent(
                        event_id=event_id,
                        timestamp=timestamp,
                        query=query,
                        source=self.source,
                        response=self._optional_text(
                            row.get(self.columns.response)
                            if self.columns.response
                            else None
                        ),
                        retrieved_documents=documents,
                        latency_ms=self._optional_float(
                            row.get(self.columns.latency_ms)
                            if self.columns.latency_ms
                            else None
                        ),
                        status=self._optional_text(
                            row.get(self.columns.status)
                            if self.columns.status
                            else None
                        ),
                        feedback=self._optional_float(
                            row.get(self.columns.feedback)
                            if self.columns.feedback
                            else None
                        ),
                        reference_answer=self._optional_text(
                            row.get(self.columns.reference_answer)
                            if self.columns.reference_answer
                            else None
                        ),
                        metadata=metadata,
                    )

                except Exception as exc:
                    raise ValueError(
                        f"Error parsing CSV row {row_number}: {exc}"
                    ) from exc
