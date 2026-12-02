"""When the agent fails, jobs run regardless and the step keeps trying."""

import threading
import time

import pytest
from celery.signals import task_postrun
from celery.signals import task_prerun
from pytest_httpserver import HTTPServer
from werkzeug import Request
from werkzeug import Response

from celery_keepalive import KeepaliveStep
from tests.conftest import ECS_AGENT_URI
from tests.conftest import PROTECTION_PATH
from tests.conftest import FakeWorker

# The id Celery gives the job, sent with its signals.
JOB_ID = "job"

# Short, so a job sees several checks in a fraction of a second.
CHECK_INTERVAL_SECONDS = 0.05

# How long the test lets the job run while it waits for the agent's requests.
REQUESTS_TIMEOUT_SECONDS = 5

# The job's first protection is answered, the next fails, then one is answered.
AGENT_ANSWERS = [200, 500, 200]

# The job's first protection fails, then the next is answered.
AGENT_FAILS_FIRST = [500, 200]

# How long a silent agent keeps a request waiting: far longer than the step
# should wait for it.
AGENT_SILENCE_SECONDS = 10


def test_in_ecs_a_failed_renewal_does_not_stop_later_renewals(
    worker: FakeWorker,
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for status in AGENT_ANSWERS:
        httpserver.expect_ordered_request(
            PROTECTION_PATH,
            method="PUT",
        ).respond_with_json({}, status=status)
    monkeypatch.setenv("ECS_AGENT_URI", ECS_AGENT_URI)
    worker.app.conf.keepalive_check_interval = CHECK_INTERVAL_SECONDS
    # Kept alive, as the worker keeps its steps.
    step = KeepaliveStep(worker)  # noqa: F841

    task_prerun.send(sender=None, task_id=JOB_ID)
    deadline = time.monotonic() + REQUESTS_TIMEOUT_SECONDS
    while len(httpserver.log) < len(AGENT_ANSWERS):
        if time.monotonic() > deadline:
            break
        time.sleep(CHECK_INTERVAL_SECONDS)
    task_postrun.send(sender=None, task_id=JOB_ID)

    answers = [response.status_code for _, response in httpserver.log]
    assert answers[: len(AGENT_ANSWERS)] == AGENT_ANSWERS


def test_in_ecs_a_failed_first_protection_still_renews(
    worker: FakeWorker,
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for status in AGENT_FAILS_FIRST:
        httpserver.expect_ordered_request(
            PROTECTION_PATH,
            method="PUT",
        ).respond_with_json({}, status=status)
    monkeypatch.setenv("ECS_AGENT_URI", ECS_AGENT_URI)
    worker.app.conf.keepalive_check_interval = CHECK_INTERVAL_SECONDS
    # Kept alive, as the worker keeps its steps.
    step = KeepaliveStep(worker)  # noqa: F841

    task_prerun.send(sender=None, task_id=JOB_ID)
    deadline = time.monotonic() + REQUESTS_TIMEOUT_SECONDS
    while len(httpserver.log) < len(AGENT_FAILS_FIRST):
        if time.monotonic() > deadline:
            break
        time.sleep(CHECK_INTERVAL_SECONDS)
    task_postrun.send(sender=None, task_id=JOB_ID)

    answers = [response.status_code for _, response in httpserver.log]
    assert answers[: len(AGENT_FAILS_FIRST)] == AGENT_FAILS_FIRST


def test_in_ecs_an_agent_that_never_answers_does_not_hold_up_a_job(
    worker: FakeWorker,
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent_released = threading.Event()

    def stay_silent(request: Request) -> Response:
        agent_released.wait(AGENT_SILENCE_SECONDS)
        return Response("{}")

    httpserver.expect_request(PROTECTION_PATH, method="PUT").respond_with_handler(
        stay_silent,
    )
    monkeypatch.setenv("ECS_AGENT_URI", ECS_AGENT_URI)
    # Kept alive, as the worker keeps its steps.
    step = KeepaliveStep(worker)  # noqa: F841

    started = time.monotonic()
    task_prerun.send(sender=None, task_id=JOB_ID)
    seconds_to_start = time.monotonic() - started
    agent_released.set()
    task_postrun.send(sender=None, task_id=JOB_ID)

    assert seconds_to_start < AGENT_SILENCE_SECONDS
