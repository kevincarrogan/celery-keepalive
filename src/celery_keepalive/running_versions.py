"""Finding out which versions have workers running, and since when."""

from collections.abc import Mapping
from datetime import datetime
from typing import Protocol
from typing import cast

from celery import Celery
from celery.utils.dispatch import Signal
from celery.worker.control import inspect_command

from celery_keepalive.channels import ControlState

# The remote control command that asks a worker its version.
RUNNING_VERSION_REQUESTED = "keepalive_running_version"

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


@inspect_command(name=RUNNING_VERSION_REQUESTED)
def running_version(state: ControlState, **kwargs: object) -> dict[str, str]:
    """This worker's version, and when it started."""
    [(_receiver, answer)] = version_requested.send(sender=state.consumer.app)
    # Signals don't carry types: the answer is what report's receiver returns.
    return cast(dict[str, str], answer)
