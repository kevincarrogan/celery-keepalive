"""Stopping old workers taking new jobs once a newer version has started."""

import logging
from collections.abc import Callable
from collections.abc import Sequence
from typing import Protocol

import kombu
from celery import Celery

from celery_keepalive.channels import VersionChannel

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


class ConsumingWorker(Protocol):
    """A worker, whose consumer draining stops."""

    @property
    def consumer(self) -> Consumer: ...


class DrainPolicy(Protocol):
    """Decides whether a version the worker hears means it should drain."""

    def should_drain(self, heard_version: str, version: str) -> bool:
        """Whether the worker, on version, should drain on hearing
        heard_version."""
        ...


class AnyOtherVersion(DrainPolicy):
    """The default drain policy: drains on hearing any version but the
    worker's own."""

    def __init__(self, app: Celery) -> None:
        pass

    def should_drain(self, heard_version: str, version: str) -> bool:
        """Whether heard_version is another version."""
        return heard_version != version


class Drainer(Protocol):
    """Stops the worker taking new jobs, because it heard another version."""

    def drain(self, heard_version: str, version: str) -> None: ...


class Draining:
    """Announces the worker's version, and drains the worker when its drain
    policy says a version it hears means it should."""

    def __init__(
        self,
        version: str,
        channel: VersionChannel,
        policy: DrainPolicy,
        drainer: Drainer,
    ) -> None:
        self._version = version
        self._channel = channel
        self._policy = policy
        self._drainer = drainer

    def start(self) -> None:
        """Tells the other workers this worker's version, and listens for
        theirs."""
        self._channel.announce(self._version)
        self._channel.listen(self._on_version)

    def stop(self) -> None:
        """Stops listening: the worker is stopping."""
        self._channel.close()

    def _on_version(self, heard_version: str) -> None:
        if not self._policy.should_drain(heard_version, self._version):
            return
        self._drainer.drain(heard_version, self._version)


class WorkerDrainer:
    """Stops the worker's consumer taking jobs from any of its queues."""

    def __init__(self, worker: ConsumingWorker) -> None:
        self._worker = worker

    def drain(self, heard_version: str, version: str) -> None:
        """Lets running jobs finish, and takes no new ones."""
        logger.info(
            "celery-keepalive draining: heard version %s, and this worker is "
            "version %s, so it takes no new jobs",
            heard_version,
            version,
        )

        consumer = self._worker.consumer
        for queue in consumer.task_consumer.queues:
            consumer.call_soon(consumer.cancel_task_queue, queue.name)


class DryRunDrainer:
    """Stands in for WorkerDrainer in dry run: drains nothing, and logs what
    it would have done."""

    def drain(self, heard_version: str, version: str) -> None:
        """Leaves the worker taking jobs."""
        logger.info(
            "celery-keepalive would drain: heard version %s, and this worker "
            "is version %s, so it would take no new jobs",
            heard_version,
            version,
        )
