"""The contract tests catch a running versions class that breaks the
contract."""

import pytest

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


def test_a_class_whose_running_ignores_reports_fails_the_contract(
    pytester: pytest.Pytester,
) -> None:
    pytester.makepyfile(CONTRACT_TEST_IMPORTS + IGNORES_REPORTS)

    run = pytester.inline_run()

    report = run.matchreport("test_a_reported_version_is_running")
    assert report.outcome == "failed"
