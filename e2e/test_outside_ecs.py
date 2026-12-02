"""Outside ECS, and only there, celery-keepalive says once that it is disabled.

Runs real Celery workers in Docker Compose: one without ECS_AGENT_URI set,
one with it.
"""

from pathlib import Path

import pytest
from conftest import RunTimedJob
from conftest import WorkerLogs
from conftest import wait_for

DISABLED_MESSAGE = "celery-keepalive disabled: ECS_AGENT_URI is not set"


@pytest.mark.parametrize("worker", ["local-worker"])
def test_outside_ecs_a_worker_logs_once_that_it_is_disabled(
    worker_logs: WorkerLogs,
) -> None:
    wait_for(lambda: " ready." in worker_logs())

    assert worker_logs().count(DISABLED_MESSAGE) == 1


@pytest.mark.parametrize("worker", ["ecs-worker"])
def test_in_ecs_a_worker_does_not_log_that_it_is_disabled(
    worker_logs: WorkerLogs,
) -> None:
    wait_for(lambda: " ready." in worker_logs())

    assert DISABLED_MESSAGE not in worker_logs()


@pytest.mark.parametrize("worker", ["local-worker"])
def test_outside_ecs_a_worker_still_logs_it_once_after_running_a_job(
    worker_logs: WorkerLogs,
    run_timed_job: RunTimedJob,
    finished_file: Path,
) -> None:
    run_timed_job()
    wait_for(finished_file.exists)

    assert worker_logs().count(DISABLED_MESSAGE) == 1
