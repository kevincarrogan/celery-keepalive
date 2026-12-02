"""Outside ECS, and only there, the step says once that it is disabled."""

import logging

import pytest

from celery_keepalive import KeepaliveStep
from tests.conftest import FakeWorker

DISABLED_MESSAGE = "celery-keepalive disabled: ECS_AGENT_URI is not set"


def test_outside_ecs_the_step_logs_once_that_it_is_disabled(
    worker: FakeWorker,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)

    KeepaliveStep(worker)

    assert caplog.messages == [DISABLED_MESSAGE]


def test_in_ecs_the_step_logs_nothing(
    worker: FakeWorker,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    caplog.set_level(logging.INFO)
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")

    KeepaliveStep(worker)

    assert caplog.messages == []
