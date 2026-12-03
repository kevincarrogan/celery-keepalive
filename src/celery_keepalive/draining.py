"""Stopping old workers taking new jobs once a newer version has started."""

import logging
import threading
from collections.abc import Callable
from collections.abc import Sequence
from datetime import datetime
from datetime import timedelta
from typing import Protocol

import kombu
from celery import Celery

from celery_keepalive.channels import VersionChannel
from celery_keepalive.running_versions import RunningVersions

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


class Clock(Protocol):
    """The time now, as datetime.now(UTC) gives it."""

    def __call__(self) -> datetime: ...


class Draining:
    """Reports the worker's version, then checks every check interval which
    versions are running. Drains the worker once a newer version has run for
    the grace period, if the drain policy agrees."""

    def __init__(
        self,
        version: str,
        started_at: datetime,
        running_versions: RunningVersions,
        policy: DrainPolicy,
        drainer: Drainer,
        check_interval_seconds: float,
        grace_period: timedelta,
        clock: Clock,
    ) -> None:
        self._version = version
        self._started_at = started_at
        self._running_versions = running_versions
        self._policy = policy
        self._drainer = drainer
        self._check_interval_seconds = check_interval_seconds
        self._grace_period = grace_period
        self._clock = clock
        # Set once the worker stops, to end the checks.
        self._stopped = threading.Event()

    def start(self) -> None:
        """Reports this worker's version, and starts checking for newer
        ones."""
        self._running_versions.report(self._version, self._started_at)
        threading.Thread(target=self._check_until_stopped, daemon=True).start()

    def stop(self) -> None:
        """Stops checking: the worker is stopping."""
        self._stopped.set()

    def _check_until_stopped(self) -> None:
        """Once drained, the worker has nothing more to check for. A check
        that fails, such as one that can't reach the broker, is tried again
        at the next interval: running versions may be a project's own, so any
        failure is caught here, at the thread's edge."""
        while not self._stopped.wait(self._check_interval_seconds):
            try:
                if self._drain_if_newer():
                    return
            except Exception as error:
                logger.warning(
                    "celery-keepalive could not check which versions are "
                    "running, and will try again: %s",
                    error,
                )

    def _drain_if_newer(self) -> bool:
        """Drains the worker if a newer version has run for the grace period
        and the drain policy agrees, and says whether it did."""
        running = self._running_versions.running()
        own_started_at = running.get(self._version, self._started_at)
        newest_version, newest_started_at = max(
            running.items(),
            key=lambda version_started: version_started[1],
        )

        if newest_started_at <= own_started_at:
            return False
        if self._clock() - newest_started_at < self._grace_period:
            return False
        if not self._policy.should_drain(newest_version, self._version):
            return False

        self._drainer.drain(newest_version, self._version)
        return True


class ChannelDraining:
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
