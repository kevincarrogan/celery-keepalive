"""Finding out which versions have workers running, and since when."""

from collections.abc import Mapping
from datetime import datetime
from typing import Protocol

from celery import Celery


class RunningVersions(Protocol):
    """Knows which versions have workers running now. A worker that stops, or
    crashes, drops out on its own."""

    def __init__(self, app: Celery) -> None:
        """Called once per worker, as it starts."""
        ...

    def report(self, version: str, started_at: datetime) -> None:
        """Called once per worker, as it starts, with its version and when it
        started."""
        ...

    def running(self) -> Mapping[str, datetime]:
        """Each version with a worker running now, and when the earliest of
        those workers started."""
        ...
