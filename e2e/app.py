"""The Celery app the end-to-end tests run, set up as the README says."""

import os
import time
from pathlib import Path

from celery import Celery

from celery_keepalive import KeepaliveStep

app = Celery("e2e", broker=os.environ["BROKER_URL"])
app.steps["worker"].add(KeepaliveStep)
# Much shorter than the default, so renewals show up quickly in the tests.
app.conf.keepalive_check_interval = 1


@app.task
def timed_job(name: str, seconds: float) -> None:
    """Runs for the given seconds, then writes a file to show it finished."""
    time.sleep(seconds)
    (Path(os.environ["JOB_OUTPUT_DIR"]) / name).touch()
