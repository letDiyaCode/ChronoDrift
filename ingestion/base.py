
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Iterator

from ingestion.schema import QueryEvent


class DatasetAdapter(ABC):
    """Base interface for all ChronoDrift data adapters."""

    @abstractmethod
    def load(self) -> Iterator[QueryEvent]:
        """
        Load and normalize records into QueryEvent objects.

        Every adapter must implement this method.
        """
        raise NotImplementedError
