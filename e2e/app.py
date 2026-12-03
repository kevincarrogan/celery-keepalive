"""The Celery app the end-to-end tests run, set up as the README says."""

import os
import threading
import time
from pathlib import Path

from celery import Celery

from celery_keepalive import KeepaliveStep

app = Celery("e2e", broker=os.environ["BROKER_URL"])
app.steps["worker"].add(KeepaliveStep)
# Much shorter than the defaults, so renewals and draining show up quickly in
# the tests.
app.conf.keepalive_check_interval = 1
app.conf.keepalive_drain_grace_period = 3


@app.task
def timed_job(started_name: str, finished_name: str, seconds: float) -> None:
    """Writes a file to show it started, runs for the given seconds, then
    writes another to show it finished, holding the version of the worker
    that ran it."""
    output = Path(os.environ["JOB_OUTPUT_DIR"])
    (output / started_name).touch()
    time.sleep(seconds)
    (output / finished_name).write_text(os.environ.get("GIT_COMMIT", ""))


# Short, so a test can see Celery kill a job that hangs.
HANGING_JOB_TIME_LIMIT_SECONDS = 3


@app.task(time_limit=HANGING_JOB_TIME_LIMIT_SECONDS)
def hanging_job() -> None:
    """Never finishes on its own, so Celery kills it at its time limit."""
    threading.Event().wait()
