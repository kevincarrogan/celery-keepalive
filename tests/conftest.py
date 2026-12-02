import os
from collections.abc import Iterator
from dataclasses import dataclass
from unittest import mock

import pytest
from celery import Celery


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
