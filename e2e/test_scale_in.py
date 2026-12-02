"""In ECS, a job that is running when ECS scales in still gets to finish.

The scale_in fixture plays ECS, which never stops a protected task.
"""

import pytest
from conftest import STOP_TIMEOUT_SECONDS
from conftest import RunTimedJob
from conftest import ScaleIn
from conftest import wait_for

# Longer than the stop timeout, so Celery's warm shutdown alone can't save it.
JOB_SECONDS = STOP_TIMEOUT_SECONDS * 3


@pytest.mark.parametrize("worker", ["ecs-worker"])
def test_in_ecs_a_running_job_survives_a_scale_in(
    run_timed_job: RunTimedJob,
    scale_in: ScaleIn,
) -> None:
    job = run_timed_job(seconds=JOB_SECONDS)
    wait_for(job.started_file.exists)

    scale_in()

    wait_for(job.finished_file.exists)
