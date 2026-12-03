import os
from collections.abc import Callable
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Protocol
from unittest import mock

import pytest
from celery import Celery
from kombu import Queue

from celery_keepalive import KeepaliveStep

# Where the fake agent listens, standing in for the one ECS runs in each task.
AGENT_HOST = "127.0.0.1"
AGENT_PORT = 8001
ECS_AGENT_URI = f"http://{AGENT_HOST}:{AGENT_PORT}"

PROTECTION_PATH = "/task-protection/v1/state"

# The queues the worker consumes from.
QUEUE_NAMES = ["celery", "reports"]


@pytest.fixture(autouse=True)
def clean_environment() -> Iterator[None]:
    """Every test starts with an empty environment, so outside ECS."""
    with mock.patch.dict(os.environ, {}, clear=True):
        yield


class FakeConsumer:
    """Stands in for the worker's consumer: runs scheduled calls straight
    away, and records which queues it stops consuming from."""

    def __init__(self, app: Celery, queue_names: list[str]) -> None:
        self.app = app
        self.task_consumer = FakeTaskConsumer([Queue(name) for name in queue_names])
        self._cancelled_queues: list[str] = []

    @property
    def cancelled_queues(self) -> list[str]:
        return list(self._cancelled_queues)

    def call_soon(self, callback: Callable[..., object], *args: object) -> None:
        callback(*args)

    def cancel_task_queue(self, queue: str) -> None:
        self._cancelled_queues.append(queue)


@dataclass(frozen=True)
class FakeTaskConsumer:
    """The consumer's kombu consumer, holding the queues it consumes from."""

    queues: list[Queue]


@dataclass(frozen=True)
class FakeWorker:
    """Stands in for the worker Celery builds the step with.

    The step reads its settings from the worker's Celery app config, and
    drains its consumer.
    """

    app: Celery
    consumer: FakeConsumer


@pytest.fixture
def worker() -> FakeWorker:
    """A worker whose app has the default config, unless a test sets more,
    and whose consumer shares its app."""
    app = Celery()
    return FakeWorker(app=app, consumer=FakeConsumer(app, QUEUE_NAMES))


@pytest.fixture(scope="session")
def httpserver_listen_address() -> tuple[str, int]:
    """The fake agent listens at ECS_AGENT_URI."""
    return (AGENT_HOST, AGENT_PORT)


class BuildStep(Protocol):
    def __call__(self) -> KeepaliveStep: ...


@pytest.fixture
def build_step(worker: FakeWorker) -> Iterator[BuildStep]:
    """Builds the step for the worker, as Celery does when the worker starts,
    and stops it afterwards, as Celery does when the worker stops. Stopping
    keeps one test's step from reacting to the next test's jobs."""
    steps: list[KeepaliveStep] = []

    def build() -> KeepaliveStep:
        step = KeepaliveStep(worker)
        steps.append(step)
        return step

    yield build
    for step in steps:
        step.stop(worker)
