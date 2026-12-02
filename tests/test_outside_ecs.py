"""Outside ECS, and only there, the step says once that it is disabled."""

import logging

import pytest

from tests.conftest import BuildStep

DISABLED_MESSAGE = "celery-keepalive disabled: ECS_AGENT_URI is not set"


def test_outside_ecs_the_step_logs_once_that_it_is_disabled(
    build_step: BuildStep,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)

    build_step()

    assert caplog.messages == [DISABLED_MESSAGE]


def test_in_ecs_the_step_logs_nothing(
    build_step: BuildStep,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    caplog.set_level(logging.INFO)
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")

    build_step()

    assert caplog.messages == []
