"""Contract tests for a running versions class of your own.

Subclass RunningVersionsContract in your pytest suite, and give it a
make_running_versions fixture: see the README.
"""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Protocol

from celery_keepalive.running_versions import RunningVersions

# The version a worker reports in the contract's tests.
VERSION = "v1"

# When that worker started.
STARTED_AT = datetime(2026, 12, 3, 9, 30, tzinfo=UTC)

# When a later worker on the same version started.
LATER_STARTED_AT = STARTED_AT + timedelta(minutes=5)

# A newer version, which a worker started after VERSION.
NEWER_VERSION = "v2"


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

    def test_the_earliest_start_of_a_version_is_running(
        self,
        make_running_versions: MakeRunningVersions,
    ) -> None:
        earlier_worker = make_running_versions()
        later_worker = make_running_versions()

        earlier_worker.report(VERSION, STARTED_AT)
        later_worker.report(VERSION, LATER_STARTED_AT)

        assert later_worker.running() == {VERSION: STARTED_AT}

    def test_every_reported_version_is_running(
        self,
        make_running_versions: MakeRunningVersions,
    ) -> None:
        worker = make_running_versions()
        newer_worker = make_running_versions()

        worker.report(VERSION, STARTED_AT)
        newer_worker.report(NEWER_VERSION, LATER_STARTED_AT)

        assert worker.running() == {
            VERSION: STARTED_AT,
            NEWER_VERSION: LATER_STARTED_AT,
        }

    def test_nothing_is_running_before_a_worker_reports(
        self,
        make_running_versions: MakeRunningVersions,
    ) -> None:
        worker = make_running_versions()

        running = worker.running()

        assert running == {}
