"""Outside ECS, celery-keepalive says once that it is disabled.

Runs a real Celery worker in Docker Compose, with no ECS_AGENT_URI set.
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
        print(worker_logs(compose))


def worker_logs(stack: DockerCompose) -> str:
    return stack.get_logs("worker")[0]


def wait_for(condition: Callable[[], bool], timeout_seconds: float = 60) -> None:
    deadline = time.monotonic() + timeout_seconds
    while not condition():
        if time.monotonic() > deadline:
            raise TimeoutError("condition not met in time")
        time.sleep(0.5)


def test_outside_ecs_a_worker_logs_once_that_it_is_disabled(
    stack: DockerCompose,
) -> None:
    wait_for(lambda: " ready." in worker_logs(stack))

    assert worker_logs(stack).count(DISABLED_MESSAGE) == 1
