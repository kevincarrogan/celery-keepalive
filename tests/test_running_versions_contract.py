"""The contract tests catch a running versions class that breaks the
contract."""

import pytest

from celery_keepalive.testing import RunningVersionsContract

# Every test the contract runs.
CONTRACT_TESTS = sorted(
    name for name in vars(RunningVersionsContract) if name.startswith("test_")
)

# The start of every test module the tests below run, as a project's own suite
# would begin.
CONTRACT_TEST_IMPORTS = """
import pytest
from celery import Celery
from celery_keepalive.testing import RunningVersionsContract
"""

# A class whose running ignores what workers report, and its contract tests.
IGNORES_REPORTS = """
class IgnoresReports:
    def __init__(self, app):
        pass

    def report(self, version, started_at):
        pass

    def running(self):
        return {}


class TestIgnoresReports(RunningVersionsContract):
    @pytest.fixture
    def make_running_versions(self):
        app = Celery()
        return lambda: IgnoresReports(app)
"""

# A class that keeps the latest start for each version, not the earliest, and
# its contract tests. Its workers share one store, as a project's would.
KEEPS_LATEST_START = """
class KeepsLatestStart:
    def __init__(self, store):
        self._store = store

    def report(self, version, started_at):
        self._store[version] = started_at

    def running(self):
        return dict(self._store)


class TestKeepsLatestStart(RunningVersionsContract):
    @pytest.fixture
    def make_running_versions(self):
        store = {}
        return lambda: KeepsLatestStart(store)
"""

# A class that keeps only the last version reported, and its contract tests.
KEEPS_ONE_VERSION = """
class KeepsOneVersion:
    def __init__(self, store):
        self._store = store

    def report(self, version, started_at):
        self._store.clear()
        self._store[version] = started_at

    def running(self):
        return dict(self._store)


class TestKeepsOneVersion(RunningVersionsContract):
    @pytest.fixture
    def make_running_versions(self):
        store = {}
        return lambda: KeepsOneVersion(store)
"""

# A class that says a version is running before any worker reports one, and
# its contract tests.
INVENTS_A_VERSION = """
from datetime import UTC
from datetime import datetime


class InventsAVersion:
    def __init__(self, store):
        self._store = store

    def report(self, version, started_at):
        self._store[version] = started_at

    def running(self):
        return {"v0": datetime(2026, 1, 1, tzinfo=UTC), **self._store}


class TestInventsAVersion(RunningVersionsContract):
    @pytest.fixture
    def make_running_versions(self):
        store = {}
        return lambda: InventsAVersion(store)
"""

# A class that keeps to the contract, and its contract tests.
KEEPS_TO_THE_CONTRACT = """
class KeepsToTheContract:
    def __init__(self, store):
        self._store = store

    def report(self, version, started_at):
        earliest = min(started_at, self._store.get(version, started_at))
        self._store[version] = earliest

    def running(self):
        return dict(self._store)


class TestKeepsToTheContract(RunningVersionsContract):
    @pytest.fixture
    def make_running_versions(self):
        store = {}
        return lambda: KeepsToTheContract(store)
"""


def test_a_class_whose_running_ignores_reports_fails_the_contract(
    pytester: pytest.Pytester,
) -> None:
    pytester.makepyfile(CONTRACT_TEST_IMPORTS + IGNORES_REPORTS)

    run = pytester.inline_run()

    report = run.matchreport("test_a_reported_version_is_running")
    assert report.outcome == "failed"


def test_a_class_that_keeps_the_latest_start_fails_the_contract(
    pytester: pytest.Pytester,
) -> None:
    pytester.makepyfile(CONTRACT_TEST_IMPORTS + KEEPS_LATEST_START)

    run = pytester.inline_run()

    report = run.matchreport("test_the_earliest_start_of_a_version_is_running")
    assert report.outcome == "failed"


def test_a_class_that_keeps_only_one_version_fails_the_contract(
    pytester: pytest.Pytester,
) -> None:
    pytester.makepyfile(CONTRACT_TEST_IMPORTS + KEEPS_ONE_VERSION)

    run = pytester.inline_run()

    report = run.matchreport("test_every_reported_version_is_running")
    assert report.outcome == "failed"


def test_a_class_that_invents_a_version_fails_the_contract(
    pytester: pytest.Pytester,
) -> None:
    pytester.makepyfile(CONTRACT_TEST_IMPORTS + INVENTS_A_VERSION)

    run = pytester.inline_run()

    report = run.matchreport("test_nothing_is_running_before_a_worker_reports")
    assert report.outcome == "failed"


def test_a_class_that_keeps_to_the_contract_passes_every_contract_test(
    pytester: pytest.Pytester,
) -> None:
    pytester.makepyfile(CONTRACT_TEST_IMPORTS + KEEPS_TO_THE_CONTRACT)

    run = pytester.inline_run()

    passed, skipped, failed = run.listoutcomes()
    assert (skipped, failed) == ([], [])
    assert sorted(report.location[2] for report in passed) == [
        f"TestKeepsToTheContract.{name}" for name in CONTRACT_TESTS
    ]
