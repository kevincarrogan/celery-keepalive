import json
import logging
import os
import threading
import urllib.request
from typing import Protocol

from celery import Celery
from celery import bootsteps
from celery.signals import task_postrun
from celery.signals import task_prerun

logger = logging.getLogger(__name__)

DEFAULT_PROTECTION_MINUTES = 2
DEFAULT_CHECK_INTERVAL_SECONDS = 30


class Worker(Protocol):
    """The worker Celery builds the step with; the step reads its app config."""

    @property
    def app(self) -> Celery: ...


class KeepaliveStep(bootsteps.Step):
    """Keeps ECS from stopping the worker's task while it is running a job."""

    def __init__(self, worker: Worker, **kwargs: object) -> None:
        agent_uri = os.environ.get("ECS_AGENT_URI")
        if agent_uri is None:
            logger.info("celery-keepalive disabled: ECS_AGENT_URI is not set")
            return
        self._protection_url = f"{agent_uri}/task-protection/v1/state"
        self._protection_minutes: int = worker.app.conf.get(
            "keepalive_protection_minutes",
            DEFAULT_PROTECTION_MINUTES,
        )
        self._check_interval_seconds: float = worker.app.conf.get(
            "keepalive_check_interval",
            DEFAULT_CHECK_INTERVAL_SECONDS,
        )
        # Each running job's "finished" flag, by the task id Celery gives it.
        self._jobs_finished: dict[str, threading.Event] = {}
        task_prerun.connect(self._start_protecting)
        task_postrun.connect(self._stop_protecting)

    def _start_protecting(self, task_id: str, **kwargs: object) -> None:
        self._protect()
        job_finished = threading.Event()
        self._jobs_finished[task_id] = job_finished
        threading.Thread(
            target=self._renew_until,
            args=(job_finished,),
            daemon=True,
        ).start()

    def _renew_until(self, job_finished: threading.Event) -> None:
        while not job_finished.wait(self._check_interval_seconds):
            self._protect()

    def _stop_protecting(self, task_id: str, **kwargs: object) -> None:
        self._jobs_finished.pop(task_id).set()

    def _protect(self) -> None:
        body = {
            "ProtectionEnabled": True,
            "ExpiresInMinutes": self._protection_minutes,
        }
        request = urllib.request.Request(
            self._protection_url,
            data=json.dumps(body).encode(),
            headers={"Content-Type": "application/json"},
            method="PUT",
        )
        with urllib.request.urlopen(request):
            pass
