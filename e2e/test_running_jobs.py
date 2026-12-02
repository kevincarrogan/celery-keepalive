"""A worker with celery-keepalive added still runs jobs.

Runs real Celery workers in Docker Compose, in and outside ECS. The job
writes a file as its last step, so the file shows it ran to completion.
"""

from pathlib import Path

import pytest
from conftest import RunTimedJob
from conftest import wait_for


@pytest.mark.parametrize("worker", ["local-worker", "ecs-worker"])
def test_a_worker_runs_a_job_to_completion(
    run_timed_job: RunTimedJob,
    finished_file: Path,
) -> None:
    run_timed_job()

    wait_for(finished_file.exists)
