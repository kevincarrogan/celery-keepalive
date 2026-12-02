"""The Celery app the end-to-end tests run, set up as the README says."""

import os
from pathlib import Path

from celery import Celery

from celery_keepalive import KeepaliveStep

app = Celery("e2e", broker=os.environ["BROKER_URL"])
app.steps["worker"].add(KeepaliveStep)


@app.task
def job(name: str) -> None:
    (Path(os.environ["JOB_OUTPUT_DIR"]) / name).touch()
