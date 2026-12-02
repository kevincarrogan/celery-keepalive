import logging

import pytest

from celery_keepalive import KeepaliveStep

DISABLED_MESSAGE = "celery-keepalive disabled: ECS_AGENT_URI is not set"


def test_outside_ecs_the_step_logs_once_that_it_is_disabled(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)
    KeepaliveStep()

    assert caplog.messages == [DISABLED_MESSAGE]
