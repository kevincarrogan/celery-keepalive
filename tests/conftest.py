import os
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Protocol
from unittest import mock

import pytest
from celery import Celery

from celery_keepalive import KeepaliveStep

# Where the fake agent listens, standing in for the one ECS runs in each task.
AGENT_HOST = "127.0.0.1"
AGENT_PORT = 8001
ECS_AGENT_URI = f"http://{AGENT_HOST}:{AGENT_PORT}"

PROTECTION_PATH = "/task-protection/v1/state"


@pytest.fixture(autouse=True)
def clean_environment() -> Iterator[None]:
    """Every test starts with an empty environment, so outside ECS."""
    with mock.patch.dict(os.environ, {}, clear=True):
        yield


@dataclass(frozen=True)
class FakeWorker:
    """Stands in for the worker Celery builds the step with.

    The step reads its settings from the worker's Celery app config.
    """

    app: Celery


@pytest.fixture
def worker() -> FakeWorker:
    """A worker whose app has the default config, unless a test sets more."""
    return FakeWorker(app=Celery())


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
