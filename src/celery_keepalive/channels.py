"""Channels workers announce their versions to each other through, for
keepalive_version_channel."""

from collections.abc import Callable

from celery import Celery

# The remote control command a worker broadcasts to announce its version.
VERSION_ANNOUNCED = "keepalive_version_announced"


class RemoteControlChannel:
    """Announces versions over the broker, with Celery's remote control."""

    def __init__(self, app: Celery) -> None:
        self._app = app

    def announce(self, version: str) -> None:
        """Tells every worker on the broker this worker's version."""
        self._app.control.broadcast(
            VERSION_ANNOUNCED,
            arguments={"version": version},
        )

    def listen(self, on_version: Callable[[str], None]) -> None:
        """Nothing yet: workers still hear versions through the
        drain_on_another_version remote control command."""
