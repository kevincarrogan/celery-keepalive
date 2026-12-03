import json
import logging
import os
import threading
import urllib.request
from collections.abc import Callable
from typing import Protocol

import kombu
from celery import Celery
from celery import bootsteps
from celery.exceptions import ImproperlyConfigured
from celery.signals import task_postrun
from celery.signals import task_prerun
from celery.utils.imports import symbol_by_name
from celery.worker.control import control_command

from celery_keepalive.channels import VERSION_ANNOUNCED

logger = logging.getLogger(__name__)

DEFAULT_PROTECTION_MINUTES = 2

# The protection periods ECS accepts, in whole minutes: up to 48 hours.
MIN_PROTECTION_MINUTES = 1
MAX_PROTECTION_MINUTES = 2880
DEFAULT_CHECK_INTERVAL_SECONDS = 30

# How long a call to the agent may take before the step gives up on it, so an
# agent that never answers can't hold up a job.
AGENT_TIMEOUT_SECONDS = 2

# The function keepalive_version names unless it is set.
DEFAULT_VERSION_FUNCTION = "celery_keepalive.versions.from_git_commit"

# The channel keepalive_version_channel names unless it is set.
DEFAULT_VERSION_CHANNEL = "celery_keepalive.channels.RemoteControlChannel"


def worker_version(app: Celery) -> str | None:
    """The worker's version, as the function keepalive_version names
    returns it."""
    version_function = app.conf.get("keepalive_version", DEFAULT_VERSION_FUNCTION)
    version: str | None = symbol_by_name(version_function)()
    return version


def protection_minutes(app: Celery) -> int:
    """keepalive_protection_minutes, within the limits ECS accepts."""
    minutes = app.conf.get("keepalive_protection_minutes", DEFAULT_PROTECTION_MINUTES)
    if (
        not isinstance(minutes, int)
        or isinstance(minutes, bool)
        or not MIN_PROTECTION_MINUTES <= minutes <= MAX_PROTECTION_MINUTES
    ):
        raise ImproperlyConfigured(
            "keepalive_protection_minutes must be a whole number from "
            f"{MIN_PROTECTION_MINUTES} to {MAX_PROTECTION_MINUTES}, not {minutes!r}",
        )
    return minutes


def check_interval_seconds(app: Celery, protection_minutes: int) -> float:
    """keepalive_check_interval, short enough to renew protection before it
    runs out."""
    seconds: float = app.conf.get(
        "keepalive_check_interval",
        DEFAULT_CHECK_INTERVAL_SECONDS,
    )
    protection_seconds = protection_minutes * 60
    if not 0 < seconds < protection_seconds:
        raise ImproperlyConfigured(
            "keepalive_check_interval must be more than 0 seconds and less than "
            f"the protection period ({protection_seconds} seconds), not {seconds!r}",
        )
    return seconds


class Worker(Protocol):
    """The worker Celery builds the step with; the step reads its app config."""

    @property
    def app(self) -> Celery: ...


class KeepaliveStep(bootsteps.StartStopStep):
    """Keeps ECS from stopping the worker's task while it is running a job."""

    def __init__(self, worker: Worker, **kwargs: object) -> None:
        self._protection_minutes = protection_minutes(worker.app)
        self._check_interval_seconds = check_interval_seconds(
            worker.app,
            self._protection_minutes,
        )
        agent_uri = os.environ.get("ECS_AGENT_URI")
        if agent_uri is None:
            logger.info("celery-keepalive disabled: ECS_AGENT_URI is not set")
            return
        self._protection_url = f"{agent_uri}/task-protection/v1/state"
        # Each running job's "finished" flag, by the task id Celery gives it.
        self._jobs_finished: dict[str, threading.Event] = {}
        task_prerun.connect(self._start_protecting)
        task_postrun.connect(self._stop_protecting)
        version = worker_version(worker.app)
        if version is None:
            return
        channel_class = worker.app.conf.get(
            "keepalive_version_channel",
            DEFAULT_VERSION_CHANNEL,
        )
        symbol_by_name(channel_class)(worker.app).announce(version)

    def stop(self, worker: Worker) -> None:
        """Takes on no new jobs once the worker stops. Jobs still running,
        as in a warm shutdown, keep renewing until they finish."""
        task_prerun.disconnect(self._start_protecting)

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
        """Asks the agent to protect the task. If it fails, the job runs
        regardless and the next check tries again."""
        try:
            self._send_protection()
        except (OSError, ProtectionFailed) as error:
            logger.warning("celery-keepalive could not protect the task: %s", error)

    def _send_protection(self) -> None:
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
        with urllib.request.urlopen(request, timeout=AGENT_TIMEOUT_SECONDS) as reply:
            try:
                parsed = json.load(reply)
            except ValueError as error:
                raise ProtectionFailed("the agent's reply was not JSON") from error
        raise_for_reported_problem(parsed)


class ProtectionFailed(Exception):
    """The agent answered, but not to say the task is protected."""


def raise_for_reported_problem(reply: dict[str, dict[str, str]]) -> None:
    """The agent reports a problem as a "failure" or an "error" in its reply."""
    if "failure" in reply:
        failure = reply["failure"]
        raise ProtectionFailed(f"{failure['Reason']}: {failure['Detail']}")
    if "error" in reply:
        error = reply["error"]
        raise ProtectionFailed(f"{error['Code']}: {error['Message']}")


class Consumer(Protocol):
    """The worker's consumer, which takes jobs from the broker."""

    @property
    def app(self) -> Celery: ...

    @property
    def task_consumer(self) -> kombu.Consumer: ...

    def call_soon(self, callback: Callable[..., object], *args: object) -> object: ...

    def cancel_task_queue(self, queue: str) -> None: ...


class ControlState(Protocol):
    """What Celery passes a remote control command about the worker."""

    @property
    def consumer(self) -> Consumer: ...


@control_command(name=VERSION_ANNOUNCED)
def drain_on_another_version(
    state: ControlState,
    version: str,
    **kwargs: object,
) -> dict[str, str]:
    """Stops this worker taking new jobs once another version has started."""
    own_version = worker_version(state.consumer.app)
    if own_version is None:
        return {"ok": "no version, so not draining"}
    if version == own_version:
        return {"ok": "same version"}
    consumer = state.consumer
    for queue in consumer.task_consumer.queues:
        consumer.call_soon(consumer.cancel_task_queue, queue.name)
    return {"ok": f"draining for version {version}"}
