"""The step says once, as it starts, whether it is enabled, and with what."""

import logging

import pytest

from celery_keepalive.settings import DEFAULT_CHECK_INTERVAL_SECONDS
from celery_keepalive.settings import DEFAULT_PROTECTION_MINUTES
from tests.conftest import BuildStep

DISABLED_MESSAGE = "celery-keepalive disabled: ECS_AGENT_URI is not set"

# With the default settings, and no version.
ENABLED_MESSAGE = (
    f"celery-keepalive enabled: protecting for {DEFAULT_PROTECTION_MINUTES} "
    f"minutes, renewing every {DEFAULT_CHECK_INTERVAL_SECONDS} seconds, "
    "with no version"
)


def test_outside_ecs_the_step_logs_once_that_it_is_disabled(
    build_step: BuildStep,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)

    build_step()

    assert caplog.messages == [DISABLED_MESSAGE]


def test_in_ecs_the_step_logs_once_that_it_is_enabled_and_with_what(
    build_step: BuildStep,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    caplog.set_level(logging.INFO)
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")

    build_step()

    assert caplog.messages == [ENABLED_MESSAGE]
