"""Keeping the task protected for as long as each job runs."""

import logging
import threading
from typing import Protocol

from celery_keepalive.agent import ProtectionFailed

logger = logging.getLogger(__name__)


class Protector(Protocol):
    """Protects the task for the protection period, or raises
    ProtectionFailed."""

    def protect(self) -> None: ...


class JobRenewals:
    """Protects the task as each job starts, then renews the protection every
    check interval, on a thread of the job's own, until the job finishes."""

    def __init__(
        self,
        protector: Protector,
        protection_minutes: int,
        check_interval_seconds: float,
    ) -> None:
        self._protector = protector
        self._protection_minutes = protection_minutes
        self._check_interval_seconds = check_interval_seconds
        # Each running job's "finished" flag, by the task id Celery gives it.
        self._jobs_finished: dict[str, threading.Event] = {}

    def start(self, task_id: str) -> None:
        """Protects the task for the job, and keeps renewing until it
        finishes."""
        self._protect(task_id)

        job_finished = threading.Event()
        self._jobs_finished[task_id] = job_finished
        threading.Thread(
            target=self._renew_until,
            args=(task_id, job_finished),
            daemon=True,
        ).start()

    def finish(self, task_id: str) -> None:
        """Stops renewing for the job. Its protection then runs out on its
        own."""
        self._jobs_finished.pop(task_id).set()
        logger.debug(
            "celery-keepalive stopped renewing for job %s: the task's protection "
            "runs out within %d minutes, unless another job renews it",
            task_id,
            self._protection_minutes,
        )

    def _renew_until(self, task_id: str, job_finished: threading.Event) -> None:
        while not job_finished.wait(self._check_interval_seconds):
            self._protect(task_id)

    def _protect(self, task_id: str) -> None:
        """If protecting fails, the job runs regardless and the next check
        tries again."""
        try:
            self._protector.protect()
        except ProtectionFailed as error:
            logger.warning(
                "celery-keepalive could not protect the task for job %s: %s",
                task_id,
                error,
            )
            return
        logger.debug(
            "celery-keepalive protected the task for %d minutes, for job %s",
            self._protection_minutes,
            task_id,
        )
