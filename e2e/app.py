"""The Celery app the end-to-end tests run, set up as the README says."""

import os

from celery import Celery

from celery_keepalive import KeepaliveStep

app = Celery("e2e", broker=os.environ["BROKER_URL"])
app.steps["worker"].add(KeepaliveStep)
