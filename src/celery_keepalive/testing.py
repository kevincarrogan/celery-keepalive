"""Contract tests for a running versions class of your own.

Subclass RunningVersionsContract in your pytest suite, and give it a
make_running_versions fixture: see the README.
"""

from datetime import UTC
from datetime import datetime
from typing import Protocol

from celery_keepalive.running_versions import RunningVersions

# The version a worker reports in the contract's tests.
VERSION = "v1"

# When that worker started.
STARTED_AT = datetime(2026, 12, 3, 9, 30, tzinfo=UTC)


class MakeRunningVersions(Protocol):
    """Builds the running versions for one worker as it starts. Every call
    shares one backing store, as the workers of a deployment would."""

    def __call__(self) -> RunningVersions: ...


class RunningVersionsContract:
    """The tests a running versions class must pass to keep to the contract."""

    def test_a_reported_version_is_running(
        self,
        make_running_versions: MakeRunningVersions,
    ) -> None:
        worker = make_running_versions()

        worker.report(VERSION, STARTED_AT)

        assert worker.running() == {VERSION: STARTED_AT}
