"""Channels workers announce their versions to each other through, for
keepalive_version_channel."""

from collections.abc import Callable
from typing import Protocol

from celery import Celery
from celery.utils.dispatch import Signal
from celery.worker.control import control_command

# The remote control command a worker broadcasts to announce its version.
VERSION_ANNOUNCED = "keepalive_version_announced"

# Sent, with the app as sender, when a worker hears another announce its
# version over remote control.
version_heard = Signal(name="keepalive_version_heard")


class VersionChannel(Protocol):
    """What workers announce their versions to each other through. Built
    with the worker's Celery app, once per worker, as it starts."""

    def announce(self, version: str) -> None:
        """Tell the other workers this worker's version."""

    def listen(self, on_version: Callable[[str], None]) -> None:
        """Call on_version with every version heard from now on."""

    def close(self) -> None:
        """Stop listening: the worker is stopping."""


class RemoteControlChannel(VersionChannel):
    """Announces and hears versions over the broker, with Celery's remote
    control."""

    def __init__(self, app: Celery) -> None:
        self._app = app
        # The signal receivers listen connected, for close to disconnect.
        self._receivers: list[Callable[..., None]] = []

    def announce(self, version: str) -> None:
        """Tells every worker on the broker this worker's version."""
        self._app.control.broadcast(
            VERSION_ANNOUNCED,
            arguments={"version": version},
        )

    def listen(self, on_version: Callable[[str], None]) -> None:
        """Calls on_version with every version this worker hears."""

        def receive(sender: Celery, version: str, **kwargs: object) -> None:
            on_version(version)

        # Held strongly, since nothing else keeps receive alive.
        version_heard.connect(receive, sender=self._app, weak=False)
        self._receivers.append(receive)

    def close(self) -> None:
        """Stops hearing versions: the worker is stopping."""
        for receive in self._receivers:
            version_heard.disconnect(receive, sender=self._app)
        self._receivers.clear()


class ControlConsumer(Protocol):
    """The worker's consumer, as a remote control command sees it."""

    @property
    def app(self) -> Celery: ...


class ControlState(Protocol):
    """What Celery passes a remote control command about the worker."""

    @property
    def consumer(self) -> ControlConsumer: ...


@control_command(name=VERSION_ANNOUNCED)
def version_announced(
    state: ControlState,
    version: str,
    **kwargs: object,
) -> dict[str, str]:
    """Passes a version another worker announced to this worker's listeners."""
    version_heard.send(sender=state.consumer.app, version=version)
    return {"ok": f"heard version {version}"}
