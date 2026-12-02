import os
from collections.abc import Iterator
from dataclasses import dataclass
from unittest import mock

import pytest
from celery import Celery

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
