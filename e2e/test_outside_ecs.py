"""Outside ECS, and only there, celery-keepalive says once that it is disabled.

Runs real Celery workers in Docker Compose: one without ECS_AGENT_URI set,
one with it.
"""

import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from testcontainers.compose import DockerCompose

DISABLED_MESSAGE = "celery-keepalive disabled: ECS_AGENT_URI is not set"


@pytest.fixture
def stack() -> Iterator[DockerCompose]:
    with DockerCompose(Path(__file__).parent, build=True) as compose:
        yield compose
        print(compose.get_logs()[0])


def worker_logs(stack: DockerCompose, worker: str) -> str:
    return stack.get_logs(worker)[0]


def wait_for(condition: Callable[[], bool], timeout_seconds: float = 60) -> None:
    deadline = time.monotonic() + timeout_seconds
    while not condition():
        if time.monotonic() > deadline:
            raise TimeoutError("condition not met in time")
        time.sleep(0.5)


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
