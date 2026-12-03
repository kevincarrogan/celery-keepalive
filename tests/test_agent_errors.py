"""When the agent fails, jobs run regardless and the step keeps trying."""

import logging
import threading
import time

import pytest
from celery.signals import task_postrun
from celery.signals import task_prerun
from pytest_httpserver import HTTPServer
from werkzeug import Request
from werkzeug import Response

from tests.conftest import ECS_AGENT_URI
from tests.conftest import PROTECTION_PATH
from tests.conftest import BuildStep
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

# How each warning about JOB_ID's failed protection starts.
COULD_NOT_PROTECT = f"celery-keepalive could not protect the task for job {JOB_ID}: "

# The agent's two ways of reporting a problem in a reply, and the warning the
# step logs for each.
TASK_ARN = "arn:aws:ecs:eu-west-2:123456789012:task/cluster/abc123"
AGENT_FAILURE = {
    "failure": {
        "Arn": TASK_ARN,
        "Reason": "TASK_NOT_VALID",
        "Detail": "The task is not part of a service.",
    },
}
AGENT_FAILURE_WARNING = (
    f"{COULD_NOT_PROTECT}TASK_NOT_VALID: The task is not part of a service."
)
AGENT_ERROR = {
    "error": {
        "Arn": TASK_ARN,
        "Code": "AccessDeniedException",
        "Message": "User is not authorized to perform ecs:UpdateTaskProtection.",
    },
}
AGENT_ERROR_WARNING = (
    f"{COULD_NOT_PROTECT}AccessDeniedException: "
    "User is not authorized to perform ecs:UpdateTaskProtection."
)

NOT_JSON_WARNING = f"{COULD_NOT_PROTECT}the agent's reply was not understood"

# How long a silent agent keeps a request waiting: far longer than the step
# should wait for it.
AGENT_SILENCE_SECONDS = 10


def test_in_ecs_a_failed_renewal_does_not_stop_later_renewals(
    worker: FakeWorker,
    build_step: BuildStep,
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
    build_step()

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
    build_step: BuildStep,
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
    build_step()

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
    build_step: BuildStep,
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
    build_step()

    started = time.monotonic()
    task_prerun.send(sender=None, task_id=JOB_ID)
    seconds_to_start = time.monotonic() - started
    agent_released.set()
    task_postrun.send(sender=None, task_id=JOB_ID)

    assert seconds_to_start < AGENT_SILENCE_SECONDS


@pytest.mark.parametrize(
    ("reply", "warning"),
    [
        (AGENT_FAILURE, AGENT_FAILURE_WARNING),
        (AGENT_ERROR, AGENT_ERROR_WARNING),
    ],
)
def test_in_ecs_a_reply_reporting_a_problem_is_logged_as_a_warning(
    build_step: BuildStep,
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    reply: dict[str, dict[str, str]],
    warning: str,
) -> None:
    httpserver.expect_request(PROTECTION_PATH, method="PUT").respond_with_json(reply)
    monkeypatch.setenv("ECS_AGENT_URI", ECS_AGENT_URI)
    build_step()

    task_prerun.send(sender=None, task_id=JOB_ID)
    task_postrun.send(sender=None, task_id=JOB_ID)

    assert [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.WARNING
    ] == [warning]


def test_in_ecs_a_reply_that_is_not_json_is_logged_as_a_warning(
    build_step: BuildStep,
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    httpserver.expect_request(PROTECTION_PATH, method="PUT").respond_with_data(
        "<html>Bad gateway</html>",
    )
    monkeypatch.setenv("ECS_AGENT_URI", ECS_AGENT_URI)
    build_step()

    task_prerun.send(sender=None, task_id=JOB_ID)
    task_postrun.send(sender=None, task_id=JOB_ID)

    assert [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.WARNING
    ] == [NOT_JSON_WARNING]
