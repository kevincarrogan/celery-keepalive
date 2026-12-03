"""celery-keepalive's settings, read from the Celery config and checked."""

from collections.abc import Callable
from typing import Self

from celery import Celery
from celery.exceptions import ImproperlyConfigured
from pydantic import BaseModel
from pydantic import ConfigDict
from pydantic import Field
from pydantic import ImportString
from pydantic import ValidationError
from pydantic import model_validator

from celery_keepalive.channels import RemoteControlChannel
from celery_keepalive.channels import VersionChannel
from celery_keepalive.draining import AnyOtherVersion
from celery_keepalive.draining import DrainPolicy
from celery_keepalive.running_versions import RunningVersions
from celery_keepalive.versions import from_git_commit

DEFAULT_PROTECTION_MINUTES = 2

# The protection periods ECS accepts, in whole minutes: up to 48 hours.
MIN_PROTECTION_MINUTES = 1
MAX_PROTECTION_MINUTES = 2880

DEFAULT_CHECK_INTERVAL_SECONDS = 30

# Three check intervals: long enough that a release whose workers crash soon
# after starting never drains the workers before it.
DEFAULT_DRAIN_GRACE_PERIOD_SECONDS = 90

# What every celery-keepalive setting's name starts with.
SETTING_PREFIX = "keepalive_"


class Settings(BaseModel):
    """The keepalive_ settings, each within the limits it must keep to. Any
    other keepalive_ setting is a mistake, such as a typo."""

    model_config = ConfigDict(frozen=True, validate_default=True, extra="forbid")

    keepalive_protection_minutes: int = Field(
        default=DEFAULT_PROTECTION_MINUTES,
        strict=True,
        ge=MIN_PROTECTION_MINUTES,
        le=MAX_PROTECTION_MINUTES,
    )

    keepalive_check_interval: float = Field(
        default=DEFAULT_CHECK_INTERVAL_SECONDS,
        gt=0,
    )

    keepalive_drain_grace_period: float = Field(
        default=DEFAULT_DRAIN_GRACE_PERIOD_SECONDS,
        ge=0,
    )

    # None, until running versions over remote control replaces the channel.
    keepalive_running_versions: (
        ImportString[Callable[[Celery], RunningVersions]] | None
    ) = None

    keepalive_dry_run: bool = Field(default=False, strict=True)

    keepalive_version: ImportString[Callable[[], str | None]] = Field(
        default=from_git_commit,
    )

    keepalive_version_channel: ImportString[Callable[[Celery], VersionChannel]] = Field(
        default=RemoteControlChannel,
    )

    keepalive_drain_policy: ImportString[Callable[[Celery], DrainPolicy]] = Field(
        default=AnyOtherVersion,
    )

    @model_validator(mode="after")
    def check_interval_renews_before_protection_runs_out(self) -> Self:
        protection_seconds = self.keepalive_protection_minutes * 60
        if self.keepalive_check_interval >= protection_seconds:
            raise ValueError(
                "keepalive_check_interval must be less than the protection "
                f"period ({protection_seconds} seconds)",
            )
        return self


def settings(app: Celery) -> Settings:
    """The app's keepalive_ settings, or ImproperlyConfigured naming the
    one that is wrong."""
    configured = {
        name: value
        for name, value in app.conf.items()
        if name.startswith(SETTING_PREFIX)
    }
    try:
        return Settings.model_validate(configured)
    except ValidationError as error:
        raise ImproperlyConfigured(str(error)) from error
