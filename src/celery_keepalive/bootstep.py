import logging
import os
from collections.abc import Callable
from collections.abc import Sequence
from typing import Protocol

import kombu
from celery import Celery
from celery import bootsteps
from celery.signals import task_postrun
from celery.signals import task_prerun

from celery_keepalive.agent import EcsAgent
from celery_keepalive.renewals import JobRenewals
from celery_keepalive.settings import VersionChannel
from celery_keepalive.settings import settings

logger = logging.getLogger(__name__)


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
        # The channel the worker hears versions through, once it listens.
        self._channel: VersionChannel | None = None
        protection_minutes = configured.keepalive_protection_minutes
        check_interval_seconds = configured.keepalive_check_interval

        agent_uri = os.environ.get("ECS_AGENT_URI")
        if agent_uri is None:
            logger.info("celery-keepalive disabled: ECS_AGENT_URI is not set")
            return

        version = configured.keepalive_version()
        logger.info(
            "celery-keepalive enabled: protecting for %d minutes, renewing "
            "every %g seconds, %s",
            protection_minutes,
            check_interval_seconds,
            "with no version" if version is None else f"as version {version}",
        )

        self._renewals = JobRenewals(
            EcsAgent(agent_uri, protection_minutes),
            protection_minutes,
            check_interval_seconds,
        )
        task_prerun.connect(self._start_protecting)
        task_postrun.connect(self._stop_protecting)

        if version is None:
            return
        self._channel = configured.keepalive_version_channel(worker.app)
        self._channel.announce(version)

        def drain_on_another(heard_version: str) -> None:
            if heard_version != version:
                logger.info(
                    "celery-keepalive draining: heard version %s, and this "
                    "worker is version %s, so it takes no new jobs",
                    heard_version,
                    version,
                )
                stop_taking_jobs(worker.consumer)

        self._channel.listen(drain_on_another)

    def stop(self, worker: Worker) -> None:
        """Takes on no new jobs once the worker stops, and stops hearing
        versions. Jobs still running, as in a warm shutdown, keep renewing
        until they finish."""
        task_prerun.disconnect(self._start_protecting)
        if self._channel is not None:
            self._channel.close()

    def _start_protecting(self, task_id: str, **kwargs: object) -> None:
        self._renewals.start(task_id)

    def _stop_protecting(self, task_id: str, **kwargs: object) -> None:
        self._renewals.finish(task_id)


def stop_taking_jobs(consumer: Consumer) -> None:
    """Stops the consumer taking jobs from any of its queues."""
    for queue in consumer.task_consumer.queues:
        consumer.call_soon(consumer.cancel_task_queue, queue.name)
