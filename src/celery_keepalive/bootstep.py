import json
import logging
import os
import threading
import urllib.request
from collections.abc import Callable
from collections.abc import Sequence
from typing import Protocol

import kombu
from celery import Celery
from celery import bootsteps
from celery.signals import task_postrun
from celery.signals import task_prerun
from celery.worker.control import control_command
from pydantic import BaseModel
from pydantic import ConfigDict
from pydantic import ValidationError
from pydantic.alias_generators import to_pascal

from celery_keepalive.channels import VERSION_ANNOUNCED
from celery_keepalive.settings import settings

logger = logging.getLogger(__name__)

# How long a call to the agent may take before the step gives up on it, so an
# agent that never answers can't hold up a job.
AGENT_TIMEOUT_SECONDS = 2


def worker_version(app: Celery) -> str | None:
    """The worker's version, as the function keepalive_version names
    returns it."""
    return settings(app).keepalive_version()


class TaskConsumer(Protocol):
    """The consumer's kombu consumer; draining reads the queues it takes
    jobs from."""

    @property
    def queues(self) -> Sequence[kombu.Queue]: ...


class Consumer(Protocol):
    """The worker's consumer, which takes jobs from the broker."""

    @property
    def app(self) -> Celery: ...

    @property
    def task_consumer(self) -> TaskConsumer: ...

    def call_soon(self, callback: Callable[..., object], *args: object) -> object: ...

    def cancel_task_queue(self, queue: str) -> None: ...


class Worker(Protocol):
    """The worker Celery builds the step with. The step reads its app config,
    and drains its consumer."""

    @property
    def app(self) -> Celery: ...

    @property
    def consumer(self) -> Consumer: ...


class KeepaliveStep(bootsteps.StartStopStep):
    """Keeps ECS from stopping the worker's task while it is running a job."""

    def __init__(self, worker: Worker, **kwargs: object) -> None:
        configured = settings(worker.app)
        self._protection_minutes = configured.keepalive_protection_minutes
        self._check_interval_seconds = configured.keepalive_check_interval

        agent_uri = os.environ.get("ECS_AGENT_URI")
        if agent_uri is None:
            logger.info("celery-keepalive disabled: ECS_AGENT_URI is not set")
            return
        self._protection_url = f"{agent_uri}/task-protection/v1/state"

        # Each running job's "finished" flag, by the task id Celery gives it.
        self._jobs_finished: dict[str, threading.Event] = {}
        task_prerun.connect(self._start_protecting)
        task_postrun.connect(self._stop_protecting)

        version = configured.keepalive_version()
        if version is None:
            return
        channel = configured.keepalive_version_channel(worker.app)
        channel.announce(version)

        def drain_on_another(heard_version: str) -> None:
            if heard_version != version:
                stop_taking_jobs(worker.consumer)

        channel.listen(drain_on_another)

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

        with urllib.request.urlopen(request, timeout=AGENT_TIMEOUT_SECONDS) as response:
            reply_json = response.read()

        try:
            reply = ProtectionReply.model_validate_json(reply_json)
        except ValidationError as error:
            raise ProtectionFailed("the agent's reply was not understood") from error
        reply.raise_for_reported_problem()


class ProtectionFailed(Exception):
    """The agent answered, but not to say the task is protected."""


class AgentFailure(BaseModel):
    """ECS refused to protect the task, as the agent reports it."""

    model_config = ConfigDict(alias_generator=to_pascal)

    reason: str
    detail: str


class AgentError(BaseModel):
    """The agent couldn't ask ECS to protect the task, as it reports it."""

    model_config = ConfigDict(alias_generator=to_pascal)

    code: str
    message: str


class ProtectionReply(BaseModel):
    """The agent's reply to a request to protect the task."""

    failure: AgentFailure | None = None
    error: AgentError | None = None

    def raise_for_reported_problem(self) -> None:
        """The agent reports a problem as a "failure" or an "error"."""
        if self.failure is not None:
            raise ProtectionFailed(f"{self.failure.reason}: {self.failure.detail}")
        if self.error is not None:
            raise ProtectionFailed(f"{self.error.code}: {self.error.message}")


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

    stop_taking_jobs(state.consumer)
    return {"ok": f"draining for version {version}"}


def stop_taking_jobs(consumer: Consumer) -> None:
    """Stops the consumer taking jobs from any of its queues."""
    for queue in consumer.task_consumer.queues:
        consumer.call_soon(consumer.cancel_task_queue, queue.name)
