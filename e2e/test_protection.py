"""In ECS, celery-keepalive keeps the task protected while a job runs.

WireMock plays the ECS agent and remembers whether the task is protected,
which is what ECS goes by when it scales in.
"""

import json
import time
import urllib.request
from typing import Protocol

import pytest
from conftest import RunHangingJob
from conftest import RunTimedJob
from conftest import WorkerLogs
from conftest import wait_for
from testcontainers.compose import DockerCompose

PROTECTION_PATH = "/task-protection/v1/state"

# How long the test gives the worker to protect its task.
PROTECTION_TIMEOUT_SECONDS = 30

# How long the test gives the worker to renew its task's protection.
RENEWAL_TIMEOUT_SECONDS = 15

# Longer than either timeout, so whatever the test sees happens while the
# job is still running.
JOB_SECONDS = PROTECTION_TIMEOUT_SECONDS * 2

# The protection when the job starts, then at least one renewal.
RENEWED_PROTECT_REQUESTS = 2

# keepalive_check_interval in app.py.
CHECK_INTERVAL_SECONDS = 1

# Long enough for the job to renew its protection a few times.
SHORT_JOB_SECONDS = CHECK_INTERVAL_SECONDS * 3

# Outlasts SHORT_JOB_SECONDS, so two jobs overlap and the short one finishes first.
LONG_JOB_SECONDS = SHORT_JOB_SECONDS * 2

# What Celery logs when it kills a job at its time limit.
CELERY_KILLED_THE_JOB = "Hard time limit"

# How long the test watches for renewals after the job has finished.
AFTER_JOB_SECONDS = CHECK_INTERVAL_SECONDS * 5


@pytest.fixture
def agent_admin_url(stack: DockerCompose) -> str:
    """Where WireMock, playing the agent, answers questions about itself."""
    host, port = stack.get_service_host_and_port("wiremock", 8080)
    return f"http://{host}:{port}/__admin"


class ProtectionState(Protocol):
    def __call__(self) -> str: ...


@pytest.fixture
def protection_state(agent_admin_url: str) -> ProtectionState:
    """What the agent holds for the task, as WireMock's scenario state."""

    def read() -> str:
        with urllib.request.urlopen(f"{agent_admin_url}/scenarios") as response:
            (scenario,) = json.load(response)["scenarios"]
        return str(scenario["state"])

    return read


class ProtectRequests(Protocol):
    def __call__(self) -> int: ...


@pytest.fixture
def protect_requests(agent_admin_url: str) -> ProtectRequests:
    """How many requests to protect the task the agent has received."""

    def count() -> int:
        query = {
            "method": "PUT",
            "url": PROTECTION_PATH,
            "bodyPatterns": [
                {"matchesJsonPath": "$[?(@.ProtectionEnabled == true)]"},
            ],
        }
        request = urllib.request.Request(
            f"{agent_admin_url}/requests/count",
            data=json.dumps(query).encode(),
            method="POST",
        )
        with urllib.request.urlopen(request) as response:
            return int(json.load(response)["count"])

    return count


@pytest.mark.parametrize("worker", ["ecs-worker"])
def test_in_ecs_a_busy_worker_protects_its_task(
    run_timed_job: RunTimedJob,
    protection_state: ProtectionState,
) -> None:
    run_timed_job(seconds=JOB_SECONDS)

    wait_for(
        lambda: protection_state() == "protected",
        timeout_seconds=PROTECTION_TIMEOUT_SECONDS,
    )


@pytest.mark.parametrize("worker", ["ecs-worker"])
def test_in_ecs_a_long_job_keeps_renewing_its_tasks_protection(
    run_timed_job: RunTimedJob,
    protect_requests: ProtectRequests,
) -> None:
    run_timed_job(seconds=JOB_SECONDS)

    wait_for(
        lambda: protect_requests() >= RENEWED_PROTECT_REQUESTS,
        timeout_seconds=RENEWAL_TIMEOUT_SECONDS,
    )


@pytest.mark.parametrize("worker", ["ecs-worker"])
def test_in_ecs_a_finished_job_stops_renewing_its_tasks_protection(
    run_timed_job: RunTimedJob,
    protect_requests: ProtectRequests,
) -> None:
    finished_file = run_timed_job(seconds=SHORT_JOB_SECONDS)
    wait_for(finished_file.exists)
    # The job writes its finished-file just before Celery says it has finished.
    time.sleep(CHECK_INTERVAL_SECONDS)
    requests_once_finished = protect_requests()

    time.sleep(AFTER_JOB_SECONDS)

    assert protect_requests() == requests_once_finished


@pytest.mark.parametrize("worker", ["ecs-worker"])
def test_in_ecs_a_job_killed_at_its_time_limit_stops_renewing(
    run_hanging_job: RunHangingJob,
    worker_logs: WorkerLogs,
    protect_requests: ProtectRequests,
) -> None:
    run_hanging_job()
    wait_for(lambda: CELERY_KILLED_THE_JOB in worker_logs())
    requests_once_killed = protect_requests()

    time.sleep(AFTER_JOB_SECONDS)

    assert protect_requests() == requests_once_killed


@pytest.mark.parametrize("worker", ["ecs-threads-worker"])
def test_in_ecs_overlapping_jobs_stop_renewing_once_both_finish(
    run_timed_job: RunTimedJob,
    protect_requests: ProtectRequests,
) -> None:
    short_job_finished = run_timed_job(seconds=SHORT_JOB_SECONDS)
    long_job_finished = run_timed_job(seconds=LONG_JOB_SECONDS)
    wait_for(short_job_finished.exists)
    wait_for(long_job_finished.exists)
    # The job writes its finished-file just before Celery says it has finished.
    time.sleep(CHECK_INTERVAL_SECONDS)
    requests_once_both_finished = protect_requests()

    time.sleep(AFTER_JOB_SECONDS)

    assert protect_requests() == requests_once_both_finished
