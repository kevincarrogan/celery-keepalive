"""In ECS, celery-keepalive keeps the task protected while a job runs.

WireMock plays the ECS agent and remembers whether the task is protected,
which is what ECS goes by when it scales in.
"""

import json
import urllib.request

import pytest
from conftest import RunTimedJob
from conftest import wait_for
from testcontainers.compose import DockerCompose

# How long the test gives the worker to protect its task.
PROTECTION_TIMEOUT_SECONDS = 30

# Longer than PROTECTION_TIMEOUT_SECONDS, so any protection seen happens
# while the job is still running.
JOB_SECONDS = PROTECTION_TIMEOUT_SECONDS * 2


def protection_state(stack: DockerCompose) -> str:
    host, port = stack.get_service_host_and_port("wiremock", 8080)
    with urllib.request.urlopen(f"http://{host}:{port}/__admin/scenarios") as response:
        (scenario,) = json.load(response)["scenarios"]
    return str(scenario["state"])


@pytest.mark.parametrize("worker", ["ecs-worker"])
def test_in_ecs_a_busy_worker_protects_its_task(
    stack: DockerCompose,
    run_timed_job: RunTimedJob,
) -> None:
    run_timed_job(seconds=JOB_SECONDS)

    wait_for(
        lambda: protection_state(stack) == "protected",
        timeout_seconds=PROTECTION_TIMEOUT_SECONDS,
    )
