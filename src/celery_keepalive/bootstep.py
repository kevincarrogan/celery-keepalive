import logging
import os
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Protocol

from celery import Celery
from celery import bootsteps
from celery.signals import task_postrun
from celery.signals import task_prerun

from celery_keepalive.agent import DryRunAgent
from celery_keepalive.agent import EcsAgent
from celery_keepalive.draining import ChannelDraining
from celery_keepalive.draining import Consumer
from celery_keepalive.draining import Draining
from celery_keepalive.draining import DryRunDrainer
from celery_keepalive.draining import WorkerDrainer
from celery_keepalive.renewals import JobRenewals
from celery_keepalive.settings import settings

logger = logging.getLogger(__name__)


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
        # Draining, once the worker has a version to drain by.
        self._draining: Draining | ChannelDraining | None = None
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

        agent = (
            DryRunAgent(protection_minutes)
            if configured.keepalive_dry_run
            else EcsAgent(agent_uri, protection_minutes)
        )
        self._renewals = JobRenewals(agent, check_interval_seconds)
        task_prerun.connect(self._start_protecting)
        task_postrun.connect(self._stop_protecting)

        if version is None:
            return
        drainer = (
            DryRunDrainer() if configured.keepalive_dry_run else WorkerDrainer(worker)
        )
        policy = configured.keepalive_drain_policy(worker.app)
        if configured.keepalive_running_versions is None:
            self._draining = ChannelDraining(
                version,
                configured.keepalive_version_channel(worker.app),
                policy,
                drainer,
            )
        else:
            self._draining = Draining(
                version,
                datetime.now(UTC),
                configured.keepalive_running_versions(worker.app),
                policy,
                drainer,
                check_interval_seconds,
                timedelta(seconds=configured.keepalive_drain_grace_period),
                lambda: datetime.now(UTC),
            )
        self._draining.start()

    def stop(self, worker: Worker) -> None:
        """Takes on no new jobs once the worker stops, and stops hearing
        versions. Jobs still running, as in a warm shutdown, keep renewing
        until they finish."""
        task_prerun.disconnect(self._start_protecting)
        if self._draining is not None:
            self._draining.stop()

    def _start_protecting(self, task_id: str, **kwargs: object) -> None:
        self._renewals.start(task_id)

    def _stop_protecting(self, task_id: str, **kwargs: object) -> None:
        self._renewals.finish(task_id)
