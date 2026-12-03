"""During a deployment, old workers drain.

Once a new version's worker has been running for the grace period, an old
worker takes no new jobs but still finishes the ones it already has.
"""

import pytest
from conftest import DeployNewVersion
from conftest import RunTimedJob
from conftest import WorkerLogs
from conftest import wait_for

# GIT_COMMIT for old-worker and new-worker in compose.yml.
OLD_VERSION = "v1"
NEW_VERSION = "v2"

# What the old worker logs once the new version has run for the grace period.
DRAINING_MESSAGE = (
    f"celery-keepalive draining: newer version {NEW_VERSION} has run for the "
    f"grace period, and this worker is version {OLD_VERSION}"
)

# Long enough to still be running when the new version is deployed.
LONG_JOB_SECONDS = 10

# Enough jobs that an old worker still taking them would get some.
JOBS_AFTER_DEPLOYMENT = 6


@pytest.mark.parametrize("worker", ["old-worker"])
def test_once_a_new_version_is_running_old_workers_take_no_new_jobs(
    run_timed_job: RunTimedJob,
    deploy_new_version: DeployNewVersion,
    worker_logs: WorkerLogs,
) -> None:
    long_job = run_timed_job(seconds=LONG_JOB_SECONDS)
    wait_for(long_job.started_file.exists)

    deploy_new_version()
    wait_for(lambda: DRAINING_MESSAGE in worker_logs())
    later_jobs = [run_timed_job() for _ in range(JOBS_AFTER_DEPLOYMENT)]

    for job in [long_job, *later_jobs]:
        wait_for(job.finished_file.exists)
    assert long_job.finished_file.read_text() == OLD_VERSION
    assert [job.finished_file.read_text() for job in later_jobs] == [
        NEW_VERSION,
    ] * JOBS_AFTER_DEPLOYMENT
