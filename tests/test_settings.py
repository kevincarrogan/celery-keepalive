"""A worker with a setting outside its limits refuses to start."""

import re

import pytest
from celery.exceptions import ImproperlyConfigured

from celery_keepalive import DEFAULT_PROTECTION_MINUTES
from tests.conftest import BuildStep
from tests.conftest import FakeWorker

# The default protection period, which the check interval must be shorter than.
PROTECTION_SECONDS = DEFAULT_PROTECTION_MINUTES * 60


@pytest.mark.parametrize(
    "protection_minutes",
    [
        0,  # ECS protects for at least 1 minute.
        2881,  # ECS protects for at most 2880 minutes, 48 hours.
        1.5,  # ECS takes whole minutes.
    ],
)
def test_a_protection_period_outside_ecs_limits_stops_the_worker_starting(
    worker: FakeWorker,
    build_step: BuildStep,
    protection_minutes: float,
) -> None:
    worker.app.conf.keepalive_protection_minutes = protection_minutes

    with pytest.raises(
        ImproperlyConfigured,
        match=re.escape(
            "keepalive_protection_minutes must be a whole number from 1 to "
            f"2880, not {protection_minutes!r}",
        ),
    ):
        build_step()


@pytest.mark.parametrize(
    "check_interval",
    [
        0,  # A job would renew without pause.
        -1,
        PROTECTION_SECONDS,  # Protection would run out as it renewed.
        PROTECTION_SECONDS + 1,
    ],
)
def test_a_check_interval_not_shorter_than_protection_stops_the_worker_starting(
    worker: FakeWorker,
    build_step: BuildStep,
    check_interval: float,
) -> None:
    worker.app.conf.keepalive_check_interval = check_interval

    with pytest.raises(
        ImproperlyConfigured,
        match=re.escape(
            "keepalive_check_interval must be more than 0 seconds and less than "
            f"the protection period ({PROTECTION_SECONDS} seconds), "
            f"not {check_interval!r}",
        ),
    ):
        build_step()
