"""In ECS, the step keeps the task protected while each job runs."""

import logging
import time

import pytest
from celery.signals import task_postrun
from celery.signals import task_prerun
from pytest_httpserver import HTTPServer

from celery_keepalive import DEFAULT_PROTECTION_MINUTES
from tests.conftest import ECS_AGENT_URI
from tests.conftest import PROTECTION_PATH
from tests.conftest import BuildStep
from tests.conftest import FakeWorker

# The ids Celery gives jobs, sent with each job's signals.
JOB_ID = "job"
FIRST_JOB_ID = "first-job"
SECOND_JOB_ID = "second-job"

# What the step logs, at debug, once it has protected the task for JOB_ID.
PROTECTED_MESSAGE = (
    f"celery-keepalive protected the task for {DEFAULT_PROTECTION_MINUTES} "
    f"minutes, for job {JOB_ID}"
)

# What the step logs, at debug, in dry run, where it would protect the task
# for JOB_ID.
WOULD_PROTECT_MESSAGE = (
    f"celery-keepalive would protect the task for {DEFAULT_PROTECTION_MINUTES} "
    f"minutes, for job {JOB_ID}"
)

# What the step logs, at debug, once JOB_ID finishes.
STOPPED_RENEWING_MESSAGE = (
    f"celery-keepalive stopped renewing for job {JOB_ID}: the task's "
    f"protection runs out within {DEFAULT_PROTECTION_MINUTES} minutes, unless "
    "another job renews it"
)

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


def test_in_ecs_a_starting_job_protects_the_task_for_the_default_period(
    build_step: BuildStep,
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    httpserver.expect_request(PROTECTION_PATH, method="PUT").respond_with_json({})
    monkeypatch.setenv("ECS_AGENT_URI", ECS_AGENT_URI)
    build_step()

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
    build_step: BuildStep,
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    httpserver.expect_request(PROTECTION_PATH, method="PUT").respond_with_json({})
    monkeypatch.setenv("ECS_AGENT_URI", ECS_AGENT_URI)
    worker.app.conf.keepalive_protection_minutes = CONFIGURED_PROTECTION_MINUTES
    build_step()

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
    build_step: BuildStep,
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    httpserver.expect_request(PROTECTION_PATH, method="PUT").respond_with_json({})
    monkeypatch.setenv("ECS_AGENT_URI", ECS_AGENT_URI)
    worker.app.conf.keepalive_check_interval = CHECK_INTERVAL_SECONDS
    build_step()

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
    build_step: BuildStep,
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    httpserver.expect_request(PROTECTION_PATH, method="PUT").respond_with_json({})
    monkeypatch.setenv("ECS_AGENT_URI", ECS_AGENT_URI)
    worker.app.conf.keepalive_check_interval = CHECK_INTERVAL_SECONDS
    build_step()
    task_prerun.send(sender=None, task_id=JOB_ID)
    time.sleep(SHORT_JOB_SECONDS)

    task_postrun.send(sender=None, task_id=JOB_ID)
    requests_once_finished = len(httpserver.log)
    time.sleep(AFTER_JOB_SECONDS)

    assert len(httpserver.log) == requests_once_finished


def test_in_ecs_overlapping_jobs_stop_renewing_once_both_finish(
    worker: FakeWorker,
    build_step: BuildStep,
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    httpserver.expect_request(PROTECTION_PATH, method="PUT").respond_with_json({})
    monkeypatch.setenv("ECS_AGENT_URI", ECS_AGENT_URI)
    worker.app.conf.keepalive_check_interval = CHECK_INTERVAL_SECONDS
    build_step()
    task_prerun.send(sender=None, task_id=FIRST_JOB_ID)
    task_prerun.send(sender=None, task_id=SECOND_JOB_ID)
    time.sleep(SHORT_JOB_SECONDS)

    task_postrun.send(sender=None, task_id=FIRST_JOB_ID)
    task_postrun.send(sender=None, task_id=SECOND_JOB_ID)
    requests_once_both_finished = len(httpserver.log)
    time.sleep(AFTER_JOB_SECONDS)

    assert len(httpserver.log) == requests_once_both_finished


def test_in_ecs_once_its_worker_stops_the_step_protects_no_new_jobs(
    worker: FakeWorker,
    build_step: BuildStep,
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    httpserver.expect_request(PROTECTION_PATH, method="PUT").respond_with_json({})
    monkeypatch.setenv("ECS_AGENT_URI", ECS_AGENT_URI)
    step = build_step()
    # As Celery does when the worker stops.
    step.stop(worker)

    task_prerun.send(sender=None, task_id=JOB_ID)
    task_postrun.send(sender=None, task_id=JOB_ID)

    assert httpserver.log == []


def test_in_ecs_each_protection_logs_at_debug_which_job_it_is_for(
    build_step: BuildStep,
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    httpserver.expect_request(PROTECTION_PATH, method="PUT").respond_with_json({})
    monkeypatch.setenv("ECS_AGENT_URI", ECS_AGENT_URI)
    build_step()
    caplog.set_level(logging.DEBUG)

    task_prerun.send(sender=None, task_id=JOB_ID)
    debug_messages_while_running = [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.DEBUG
    ]
    # Finishes the job, so it stops renewing.
    task_postrun.send(sender=None, task_id=JOB_ID)

    assert debug_messages_while_running == [PROTECTED_MESSAGE]


def test_in_ecs_a_finished_job_logs_at_debug_that_it_stopped_renewing(
    build_step: BuildStep,
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    httpserver.expect_request(PROTECTION_PATH, method="PUT").respond_with_json({})
    monkeypatch.setenv("ECS_AGENT_URI", ECS_AGENT_URI)
    build_step()
    task_prerun.send(sender=None, task_id=JOB_ID)
    caplog.set_level(logging.DEBUG)

    task_postrun.send(sender=None, task_id=JOB_ID)

    assert [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.DEBUG
    ] == [STOPPED_RENEWING_MESSAGE]


def test_in_ecs_in_dry_run_a_starting_job_sends_nothing_to_the_agent(
    worker: FakeWorker,
    build_step: BuildStep,
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    httpserver.expect_request(PROTECTION_PATH, method="PUT").respond_with_json({})
    monkeypatch.setenv("ECS_AGENT_URI", ECS_AGENT_URI)
    worker.app.conf.keepalive_dry_run = True
    build_step()

    task_prerun.send(sender=None, task_id=JOB_ID)
    task_postrun.send(sender=None, task_id=JOB_ID)

    assert httpserver.log == []


def test_in_ecs_in_dry_run_each_protection_logs_at_debug_that_it_would_protect(
    worker: FakeWorker,
    build_step: BuildStep,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", ECS_AGENT_URI)
    worker.app.conf.keepalive_dry_run = True
    build_step()
    caplog.set_level(logging.DEBUG)

    task_prerun.send(sender=None, task_id=JOB_ID)
    debug_messages_while_running = [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.DEBUG
    ]
    # Finishes the job, so it stops renewing.
    task_postrun.send(sender=None, task_id=JOB_ID)

    assert debug_messages_while_running == [WOULD_PROTECT_MESSAGE]
