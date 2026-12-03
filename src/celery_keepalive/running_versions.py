"""Finding out which versions have workers running, and since when."""

from collections.abc import Mapping
from datetime import datetime
from typing import Protocol
from typing import cast

from celery import Celery
from celery.utils.dispatch import Signal
from celery.worker.control import inspect_command
from pydantic import BaseModel
from pydantic import ValidationError

# The remote control command that asks a worker its version.
RUNNING_VERSION_REQUESTED = "keepalive_running_version"

# How long a worker waits for the others to answer, so a busy broker can't
# hold up its checks for long.
REPLY_TIMEOUT_SECONDS = 1

# Sent, with the worker's app as sender, when another worker asks this one
# its version. The worker's RemoteControlVersions answers.
version_requested = Signal(name="keepalive_version_requested")


class RunningVersions(Protocol):
    """Knows which versions have workers running now. A worker that stops, or
    crashes, drops out on its own."""

    def __init__(self, app: Celery) -> None:
        """Called once per worker, as it starts."""
        ...

    def report(self, version: str, started_at: datetime) -> None:
        """Called once per worker, as it starts, with its version and when it
        started."""
        ...

    def running(self) -> Mapping[str, datetime]:
        """Each version with a worker running now, and when the earliest of
        those workers started."""
        ...


class ControlConsumer(Protocol):
    """The worker's consumer, as a remote control command sees it."""

    @property
    def app(self) -> Celery: ...


class ControlState(Protocol):
    """What Celery passes a remote control command about the worker."""

    @property
    def consumer(self) -> ControlConsumer: ...


class RemoteControlVersions(RunningVersions):
    """The default running versions: asks the other workers over Celery's
    remote control."""

    def __init__(self, app: Celery) -> None:
        self._app = app

    def report(self, version: str, started_at: datetime) -> None:
        """Answers other workers asking this one its version, from now on."""

        def answer(**kwargs: object) -> dict[str, str]:
            return {"version": version, "started_at": started_at.isoformat()}

        version_requested.connect(answer, sender=self._app, weak=False)

    def running(self) -> Mapping[str, datetime]:
        """Asks every worker its version, and keeps the earliest start for
        each version that answers. An answer that isn't a version, such as
        an error from a worker without celery-keepalive, is left out."""
        replies = self._app.control.broadcast(
            RUNNING_VERSION_REQUESTED,
            reply=True,
            timeout=REPLY_TIMEOUT_SECONDS,
        )

        earliest_starts: dict[str, datetime] = {}
        # broadcast returns None only when it doesn't wait for replies.
        for reply in replies or []:
            for answer in reply.values():
                try:
                    running_version = RunningVersion.model_validate(answer)
                except ValidationError:
                    continue
                version = running_version.version
                started_at = running_version.started_at
                earliest_starts[version] = min(
                    started_at,
                    earliest_starts.get(version, started_at),
                )
        return earliest_starts


class RunningVersion(BaseModel):
    """A worker's answer: its version, and when it started."""

    version: str
    started_at: datetime


@inspect_command(name=RUNNING_VERSION_REQUESTED)
def running_version(
    state: ControlState,
    **kwargs: object,
) -> dict[str, str] | dict[str, None]:
    """This worker's version, and when it started. A worker with no version
    never reports one, so it answers that it has none."""
    answers = version_requested.send(sender=state.consumer.app)
    if not answers:
        return {"version": None}

    [(_receiver, answer)] = answers
    # Signals don't carry types: the answer is what report's receiver returns.
    return cast(dict[str, str], answer)
