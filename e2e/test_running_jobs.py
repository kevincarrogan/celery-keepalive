"""A worker with celery-keepalive added still runs jobs.

Runs real Celery workers in Docker Compose, in and outside ECS. The job
writes a file as its last step, so the file shows it ran to completion.
"""

import json
from pathlib import Path

import pytest
from conftest import wait_for
from testcontainers.compose import DockerCompose


def run_job(stack: DockerCompose, worker: str, name: str) -> None:
    stack.exec_in_container(
        ["celery", "--app", "app", "call", "app.job", "--args", json.dumps([name])],
        service_name=worker,
    )


@pytest.mark.parametrize("worker", ["local-worker", "ecs-worker"])
def test_a_worker_runs_a_job_to_completion(
    stack: DockerCompose,
    tmp_path: Path,
    worker: str,
) -> None:
    run_job(stack, worker, "finished")

    wait_for(lambda: (tmp_path / "finished").exists())
