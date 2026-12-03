"""A worker with a setting outside its limits refuses to start."""

import re

import pytest
from celery.exceptions import ImproperlyConfigured

from celery_keepalive import DEFAULT_PROTECTION_MINUTES
from tests.conftest import BuildStep
from tests.conftest import FakeWorker

# The default protection period, which the check interval must be shorter than.
PROTECTION_SECONDS = DEFAULT_PROTECTION_MINUTES * 60

# keepalive_dry_run, mistyped.
MISTYPED_SETTING = "keepalive_dryrun"


@pytest.mark.parametrize(
    ("protection_minutes", "reason"),
    [
        # ECS protects for at least 1 minute.
        (0, "Input should be greater than or equal to 1"),
        # ECS protects for at most 2880 minutes, 48 hours.
        (2881, "Input should be less than or equal to 2880"),
        # ECS takes whole minutes.
        (1.5, "Input should be a valid integer"),
    ],
)
def test_a_protection_period_outside_ecs_limits_stops_the_worker_starting(
    worker: FakeWorker,
    build_step: BuildStep,
    protection_minutes: float,
    reason: str,
) -> None:
    worker.app.conf.keepalive_protection_minutes = protection_minutes

    with pytest.raises(
        ImproperlyConfigured,
        match=re.escape(f"keepalive_protection_minutes\n  {reason}"),
    ):
        build_step()


@pytest.mark.parametrize(
    "check_interval",
    [
        0,  # A job would renew without pause.
        -1,
    ],
)
def test_a_check_interval_of_no_time_stops_the_worker_starting(
    worker: FakeWorker,
    build_step: BuildStep,
    check_interval: float,
) -> None:
    worker.app.conf.keepalive_check_interval = check_interval

    with pytest.raises(
        ImproperlyConfigured,
        match=re.escape("keepalive_check_interval\n  Input should be greater than 0"),
    ):
        build_step()


@pytest.mark.parametrize(
    "check_interval",
    [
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
            "keepalive_check_interval must be less than the protection period "
            f"({PROTECTION_SECONDS} seconds)",
        ),
    ):
        build_step()


def test_an_unknown_keepalive_setting_stops_the_worker_starting(
    worker: FakeWorker,
    build_step: BuildStep,
) -> None:
    worker.app.conf[MISTYPED_SETTING] = True

    with pytest.raises(
        ImproperlyConfigured,
        match=re.escape(f"{MISTYPED_SETTING}\n  Extra inputs are not permitted"),
    ):
        build_step()
