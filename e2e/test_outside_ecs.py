"""Outside ECS, and only there, celery-keepalive says once that it is disabled.

Runs real Celery workers in Docker Compose: one without ECS_AGENT_URI set,
one with it.
"""

from pathlib import Path

from conftest import run_job
from conftest import wait_for
from conftest import worker_logs
from testcontainers.compose import DockerCompose

DISABLED_MESSAGE = "celery-keepalive disabled: ECS_AGENT_URI is not set"


def test_outside_ecs_a_worker_logs_once_that_it_is_disabled(
    stack: DockerCompose,
) -> None:
    wait_for(lambda: " ready." in worker_logs(stack, "local-worker"))

    assert worker_logs(stack, "local-worker").count(DISABLED_MESSAGE) == 1


def test_in_ecs_a_worker_does_not_log_that_it_is_disabled(
    stack: DockerCompose,
) -> None:
    wait_for(lambda: " ready." in worker_logs(stack, "ecs-worker"))

    assert DISABLED_MESSAGE not in worker_logs(stack, "ecs-worker")


def test_outside_ecs_a_worker_still_logs_it_once_after_running_a_job(
    stack: DockerCompose,
    tmp_path: Path,
) -> None:
    run_job(stack, "local-worker", "finished")
    wait_for(lambda: (tmp_path / "finished").exists())

    assert worker_logs(stack, "local-worker").count(DISABLED_MESSAGE) == 1
