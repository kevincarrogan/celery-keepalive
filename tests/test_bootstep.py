import logging
import time
from dataclasses import dataclass

import pytest
from celery import Celery
from celery.signals import task_postrun
from celery.signals import task_prerun
from pytest_httpserver import HTTPServer

from celery_keepalive import DEFAULT_PROTECTION_MINUTES
from celery_keepalive import KeepaliveStep

DISABLED_MESSAGE = "celery-keepalive disabled: ECS_AGENT_URI is not set"

AGENT_HOST = "127.0.0.1"
AGENT_PORT = 8001
ECS_AGENT_URI = f"http://{AGENT_HOST}:{AGENT_PORT}"

PROTECTION_PATH = "/task-protection/v1/state"

# The ids Celery gives jobs, sent with each job's signals.
JOB_ID = "job"
FIRST_JOB_ID = "first-job"
SECOND_JOB_ID = "second-job"

# Any period other than the default, so the test shows the setting is used.
CONFIGURED_PROTECTION_MINUTES = DEFAULT_PROTECTION_MINUTES + 3

# Short, so a job sees several checks in a fraction of a second.
CHECK_INTERVAL_SECONDS = 0.05

# The protection when the job starts, then two renewals.
PROTECTIONS_WITH_RENEWALS = 3

# How long the test lets the job run while it waits for the renewals.
RENEWAL_TIMEOUT_SECONDS = 5

# Long enough for a job to renew its protection a few times.
SHORT_JOB_SECONDS = CHECK_INTERVAL_SECONDS * 3

# How long the test watches for renewals after the job has finished.
AFTER_JOB_SECONDS = CHECK_INTERVAL_SECONDS * 5


@dataclass(frozen=True)
class FakeWorker:
    """Stands in for the worker Celery builds the step with.

    The step reads its settings from the worker's Celery app config.
    """

    app: Celery


@pytest.fixture
def worker() -> FakeWorker:
    """A worker whose app has the default config, unless a test sets more."""
    return FakeWorker(app=Celery())


@pytest.fixture(scope="session")
def httpserver_listen_address() -> tuple[str, int]:
    """The fake agent listens at ECS_AGENT_URI."""
    return (AGENT_HOST, AGENT_PORT)


def test_outside_ecs_the_step_logs_once_that_it_is_disabled(
    worker: FakeWorker,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)

    KeepaliveStep(worker)

    assert caplog.messages == [DISABLED_MESSAGE]


def test_in_ecs_the_step_logs_nothing(
    worker: FakeWorker,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    caplog.set_level(logging.INFO)
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")

    KeepaliveStep(worker)

    assert caplog.messages == []


def test_in_ecs_a_starting_job_protects_the_task_for_the_default_period(
    worker: FakeWorker,
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    httpserver.expect_request(PROTECTION_PATH, method="PUT").respond_with_json({})
    monkeypatch.setenv("ECS_AGENT_URI", ECS_AGENT_URI)
    # Kept alive, as the worker keeps its steps.
    step = KeepaliveStep(worker)  # noqa: F841

    task_prerun.send(sender=None, task_id=JOB_ID)
    task_postrun.send(sender=None, task_id=JOB_ID)

    requests = [(request.path, request.json) for request, _ in httpserver.log]
    assert requests == [
        (
            PROTECTION_PATH,
            {"ProtectionEnabled": True, "ExpiresInMinutes": DEFAULT_PROTECTION_MINUTES},
        ),
    ]


def test_in_ecs_a_starting_job_protects_the_task_for_the_configured_period(
    worker: FakeWorker,
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    httpserver.expect_request(PROTECTION_PATH, method="PUT").respond_with_json({})
    monkeypatch.setenv("ECS_AGENT_URI", ECS_AGENT_URI)
    worker.app.conf.keepalive_protection_minutes = CONFIGURED_PROTECTION_MINUTES
    # Kept alive, as the worker keeps its steps.
    step = KeepaliveStep(worker)  # noqa: F841

    task_prerun.send(sender=None, task_id=JOB_ID)
    task_postrun.send(sender=None, task_id=JOB_ID)

    requests = [(request.path, request.json) for request, _ in httpserver.log]
    assert requests == [
        (
            PROTECTION_PATH,
            {
                "ProtectionEnabled": True,
                "ExpiresInMinutes": CONFIGURED_PROTECTION_MINUTES,
            },
        ),
    ]


def test_in_ecs_a_running_job_renews_its_tasks_protection(
    worker: FakeWorker,
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    httpserver.expect_request(PROTECTION_PATH, method="PUT").respond_with_json({})
    monkeypatch.setenv("ECS_AGENT_URI", ECS_AGENT_URI)
    worker.app.conf.keepalive_check_interval = CHECK_INTERVAL_SECONDS
    # Kept alive, as the worker keeps its steps.
    step = KeepaliveStep(worker)  # noqa: F841

    task_prerun.send(sender=None, task_id=JOB_ID)
    deadline = time.monotonic() + RENEWAL_TIMEOUT_SECONDS
    while len(httpserver.log) < PROTECTIONS_WITH_RENEWALS:
        if time.monotonic() > deadline:
            break
        time.sleep(CHECK_INTERVAL_SECONDS)
    task_postrun.send(sender=None, task_id=JOB_ID)

    requests = [(request.path, request.json) for request, _ in httpserver.log]
    protection = (
        PROTECTION_PATH,
        {"ProtectionEnabled": True, "ExpiresInMinutes": DEFAULT_PROTECTION_MINUTES},
    )
    assert (
        requests[:PROTECTIONS_WITH_RENEWALS] == [protection] * PROTECTIONS_WITH_RENEWALS
    )


def test_in_ecs_a_finished_job_stops_renewing_its_tasks_protection(
    worker: FakeWorker,
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    httpserver.expect_request(PROTECTION_PATH, method="PUT").respond_with_json({})
    monkeypatch.setenv("ECS_AGENT_URI", ECS_AGENT_URI)
    worker.app.conf.keepalive_check_interval = CHECK_INTERVAL_SECONDS
    # Kept alive, as the worker keeps its steps.
    step = KeepaliveStep(worker)  # noqa: F841
    task_prerun.send(sender=None, task_id=JOB_ID)
    time.sleep(SHORT_JOB_SECONDS)

    task_postrun.send(sender=None, task_id=JOB_ID)
    requests_once_finished = len(httpserver.log)
    time.sleep(AFTER_JOB_SECONDS)

    assert len(httpserver.log) == requests_once_finished


def test_in_ecs_overlapping_jobs_stop_renewing_once_both_finish(
    worker: FakeWorker,
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    httpserver.expect_request(PROTECTION_PATH, method="PUT").respond_with_json({})
    monkeypatch.setenv("ECS_AGENT_URI", ECS_AGENT_URI)
    worker.app.conf.keepalive_check_interval = CHECK_INTERVAL_SECONDS
    # Kept alive, as the worker keeps its steps.
    step = KeepaliveStep(worker)  # noqa: F841
    task_prerun.send(sender=None, task_id=FIRST_JOB_ID)
    task_prerun.send(sender=None, task_id=SECOND_JOB_ID)
    time.sleep(SHORT_JOB_SECONDS)

    task_postrun.send(sender=None, task_id=FIRST_JOB_ID)
    task_postrun.send(sender=None, task_id=SECOND_JOB_ID)
    requests_once_both_finished = len(httpserver.log)
    time.sleep(AFTER_JOB_SECONDS)

    assert len(httpserver.log) == requests_once_both_finished
