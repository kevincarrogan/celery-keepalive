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


class Draining:
    """Announces the worker's version, and stops the worker taking new jobs
    when it hears another."""

    def __init__(
        self,
        version: str,
        channel: VersionChannel,
        worker: ConsumingWorker,
        dry_run: bool,
    ) -> None:
        self._version = version
        self._channel = channel
        self._worker = worker
        self._dry_run = dry_run

    def start(self) -> None:
        """Tells the other workers this worker's version, and listens for
        theirs."""
        self._channel.announce(self._version)
        self._channel.listen(self._on_version)

    def stop(self) -> None:
        """Stops listening: the worker is stopping."""
        self._channel.close()

    def _on_version(self, heard_version: str) -> None:
        if heard_version == self._version:
            return

        if self._dry_run:
            logger.info(
                "celery-keepalive would drain: heard version %s, and this "
                "worker is version %s, so it would take no new jobs",
                heard_version,
                self._version,
            )
            return

        logger.info(
            "celery-keepalive draining: heard version %s, and this worker is "
            "version %s, so it takes no new jobs",
            heard_version,
            self._version,
        )
        stop_taking_jobs(self._worker.consumer)


def stop_taking_jobs(consumer: Consumer) -> None:
    """Stops the consumer taking jobs from any of its queues."""
    for queue in consumer.task_consumer.queues:
        consumer.call_soon(consumer.cancel_task_queue, queue.name)
