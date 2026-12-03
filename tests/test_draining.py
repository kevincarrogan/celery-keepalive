"""During a deployment, workers tell each other their versions so old ones drain."""

import logging
import sys
from collections.abc import Callable
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import pytest
from celery import Celery
from celery.app.control import Control
from celery.worker.control import Panel

from celery_keepalive.settings import DEFAULT_CHECK_INTERVAL_SECONDS
from celery_keepalive.settings import DEFAULT_PROTECTION_MINUTES
from tests.conftest import QUEUE_NAMES
from tests.conftest import BuildStep
from tests.conftest import FakeConsumer
from tests.conftest import FakeWorker

# The worker's version, as a deployment would set it.
VERSION = "v1"

# A version worked out by a function named in the Celery config, not GIT_COMMIT.
CONFIGURED_VERSION = "release-42"

# Where the config finds that function: release_from_image, below.
VERSION_FUNCTION = "tests.test_draining.release_from_image"

# What a worker with VERSION and the default settings logs as it starts.
ENABLED_WITH_VERSION_MESSAGE = (
    f"celery-keepalive enabled: protecting for {DEFAULT_PROTECTION_MINUTES} "
    f"minutes, renewing every {DEFAULT_CHECK_INTERVAL_SECONDS} seconds, "
    f"as version {VERSION}"
)

# A version other than VERSION, as a newer deployment's workers would have.
OTHER_VERSION = "v2"

# What a worker with VERSION logs when it hears OTHER_VERSION.
DRAINING_MESSAGE = (
    f"celery-keepalive draining: heard version {OTHER_VERSION}, and this "
    f"worker is version {VERSION}, so it takes no new jobs"
)

# What a worker with VERSION logs in dry run when it hears OTHER_VERSION.
WOULD_DRAIN_MESSAGE = (
    f"celery-keepalive would drain: heard version {OTHER_VERSION}, and this "
    f"worker is version {VERSION}, so it would take no new jobs"
)

# Where the config finds the recording channel, which the
# announced_versions fixture puts in this module.
CHANNEL_CLASS = "tests.test_draining.RecordingChannel"

# Where the config finds a drain policy that never drains: NeverDrain, below.
NEVER_DRAIN_POLICY = "tests.test_draining.NeverDrain"

# The command workers broadcast to announce their version to each other.
VERSION_ANNOUNCED = "keepalive_version_announced"


def release_from_image() -> str:
    """Stands in for a project's own way of working out its version."""
    return CONFIGURED_VERSION


class NeverDrain:
    """Stands in for a project's own drain policy, which says no to every
    version."""

    def __init__(self, app: Celery) -> None:
        pass

    def should_drain(self, heard_version: str, version: str) -> bool:
        return False


class FakeRemoteControl(Control):
    """Stands in for Celery's remote control: records broadcasts, sends none."""

    def __init__(self, app: Celery) -> None:
        super().__init__(app)
        self._broadcasts: list[tuple[str, dict[str, Any]]] = []

    @property
    def broadcasts(self) -> list[tuple[str, dict[str, Any]]]:
        return list(self._broadcasts)

    def broadcast(
        self,
        command: str,
        arguments: Mapping[str, Any] | None = None,
        *args: Any,
        **kwargs: Any,
    ) -> None:
        self._broadcasts.append((command, dict(arguments or {})))


@dataclass(frozen=True)
class FakeControlState:
    """Stands in for the state Celery passes a remote control command."""

    consumer: FakeConsumer


@pytest.fixture
def worker() -> FakeWorker:
    """A worker whose app uses the fake remote control."""
    app = Celery(control=FakeRemoteControl)
    return FakeWorker(app=app, consumer=FakeConsumer(app, QUEUE_NAMES))


@pytest.fixture
def consumer(worker: FakeWorker) -> FakeConsumer:
    """The worker's consumer."""
    return worker.consumer


@pytest.fixture
def remote_control(worker: FakeWorker) -> FakeRemoteControl:
    """The worker's app's remote control, which is the fake."""
    control = worker.app.control
    assert isinstance(control, FakeRemoteControl)
    return control


class ChannelTraffic:
    """What passes through the recording channel: the versions the worker
    announces, and versions other workers announce, which it hears."""

    def __init__(self) -> None:
        self._announced: list[str] = []
        self._listeners: list[Callable[[str], None]] = []

    @property
    def announced(self) -> list[str]:
        return list(self._announced)

    def announce(self, version: str) -> None:
        self._announced.append(version)

    def listen(self, on_version: Callable[[str], None]) -> None:
        self._listeners.append(on_version)

    def stop_listening(self, on_version: Callable[[str], None]) -> None:
        if on_version in self._listeners:
            self._listeners.remove(on_version)

    def hear(self, version: str) -> None:
        """Plays another worker announcing its version."""
        for on_version in self._listeners:
            on_version(version)


@pytest.fixture
def channel_traffic(monkeypatch: pytest.MonkeyPatch) -> ChannelTraffic:
    """The traffic through the channel CHANNEL_CLASS names."""
    traffic = ChannelTraffic()

    class RecordingChannel:
        """Stands in for a project's own channel, carrying its traffic."""

        def __init__(self, app: Celery) -> None:
            self._listeners: list[Callable[[str], None]] = []

        def announce(self, version: str) -> None:
            traffic.announce(version)

        def listen(self, on_version: Callable[[str], None]) -> None:
            self._listeners.append(on_version)
            traffic.listen(on_version)

        def close(self) -> None:
            for on_version in self._listeners:
                traffic.stop_listening(on_version)

    monkeypatch.setattr(
        sys.modules[__name__],
        "RecordingChannel",
        RecordingChannel,
        raising=False,
    )
    return traffic


def test_in_ecs_a_starting_worker_announces_its_version(
    build_step: BuildStep,
    remote_control: FakeRemoteControl,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    monkeypatch.setenv("GIT_COMMIT", VERSION)

    build_step()

    assert remote_control.broadcasts == [(VERSION_ANNOUNCED, {"version": VERSION})]


def test_in_ecs_a_worker_that_hears_another_version_stops_taking_jobs(
    build_step: BuildStep,
    consumer: FakeConsumer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    monkeypatch.setenv("GIT_COMMIT", VERSION)
    build_step()
    # Celery runs a remote control command by looking it up by name.
    handle_command = Panel.data[VERSION_ANNOUNCED]

    handle_command(FakeControlState(consumer), version=OTHER_VERSION)

    assert consumer.cancelled_queues == QUEUE_NAMES


def test_in_ecs_a_worker_with_no_version_keeps_taking_jobs_whatever_it_hears(
    build_step: BuildStep,
    consumer: FakeConsumer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    build_step()
    # Celery runs a remote control command by looking it up by name.
    handle_command = Panel.data[VERSION_ANNOUNCED]

    handle_command(FakeControlState(consumer), version=OTHER_VERSION)

    assert consumer.cancelled_queues == []


def test_in_ecs_a_starting_worker_announces_the_version_its_function_returns(
    worker: FakeWorker,
    build_step: BuildStep,
    remote_control: FakeRemoteControl,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    worker.app.conf.keepalive_version = VERSION_FUNCTION

    build_step()

    assert remote_control.broadcasts == [
        (VERSION_ANNOUNCED, {"version": CONFIGURED_VERSION}),
    ]


def test_in_ecs_a_worker_whose_function_returns_a_version_drains_on_hearing_another(
    worker: FakeWorker,
    build_step: BuildStep,
    consumer: FakeConsumer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    worker.app.conf.keepalive_version = VERSION_FUNCTION
    build_step()
    # Celery runs a remote control command by looking it up by name.
    handle_command = Panel.data[VERSION_ANNOUNCED]

    handle_command(FakeControlState(consumer), version=OTHER_VERSION)

    assert consumer.cancelled_queues == QUEUE_NAMES


def test_in_ecs_a_starting_worker_with_no_version_announces_nothing(
    build_step: BuildStep,
    remote_control: FakeRemoteControl,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")

    build_step()

    assert remote_control.broadcasts == []


def test_in_ecs_a_starting_worker_announces_through_its_configured_channel(
    worker: FakeWorker,
    build_step: BuildStep,
    channel_traffic: ChannelTraffic,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    monkeypatch.setenv("GIT_COMMIT", VERSION)
    worker.app.conf.keepalive_version_channel = CHANNEL_CLASS

    build_step()

    assert channel_traffic.announced == [VERSION]


def test_in_ecs_a_worker_whose_channel_hears_another_version_stops_taking_jobs(
    worker: FakeWorker,
    build_step: BuildStep,
    consumer: FakeConsumer,
    channel_traffic: ChannelTraffic,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    monkeypatch.setenv("GIT_COMMIT", VERSION)
    worker.app.conf.keepalive_version_channel = CHANNEL_CLASS
    build_step()

    channel_traffic.hear(OTHER_VERSION)

    assert consumer.cancelled_queues == QUEUE_NAMES


def test_in_ecs_once_its_worker_stops_a_worker_no_longer_drains(
    worker: FakeWorker,
    build_step: BuildStep,
    consumer: FakeConsumer,
    channel_traffic: ChannelTraffic,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    monkeypatch.setenv("GIT_COMMIT", VERSION)
    worker.app.conf.keepalive_version_channel = CHANNEL_CLASS
    step = build_step()
    # As Celery does when the worker stops.
    step.stop(worker)

    channel_traffic.hear(OTHER_VERSION)

    assert consumer.cancelled_queues == []


def test_in_ecs_once_its_worker_stops_a_worker_hearing_over_remote_control_no_longer_drains(
    worker: FakeWorker,
    build_step: BuildStep,
    consumer: FakeConsumer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    monkeypatch.setenv("GIT_COMMIT", VERSION)
    step = build_step()
    # As Celery does when the worker stops.
    step.stop(worker)
    # Celery runs a remote control command by looking it up by name.
    handle_command = Panel.data[VERSION_ANNOUNCED]

    handle_command(FakeControlState(consumer), version=OTHER_VERSION)

    assert consumer.cancelled_queues == []


def test_in_ecs_a_worker_with_a_version_says_so_as_it_starts(
    build_step: BuildStep,
    remote_control: FakeRemoteControl,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    monkeypatch.setenv("GIT_COMMIT", VERSION)

    build_step()

    assert caplog.messages == [ENABLED_WITH_VERSION_MESSAGE]


def test_in_ecs_a_worker_that_hears_another_version_says_it_is_draining(
    worker: FakeWorker,
    build_step: BuildStep,
    channel_traffic: ChannelTraffic,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    monkeypatch.setenv("GIT_COMMIT", VERSION)
    worker.app.conf.keepalive_version_channel = CHANNEL_CLASS
    build_step()
    caplog.clear()

    channel_traffic.hear(OTHER_VERSION)

    assert caplog.messages == [DRAINING_MESSAGE]


def test_in_ecs_a_worker_that_hears_its_own_version_keeps_taking_jobs(
    worker: FakeWorker,
    build_step: BuildStep,
    consumer: FakeConsumer,
    channel_traffic: ChannelTraffic,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    monkeypatch.setenv("GIT_COMMIT", VERSION)
    worker.app.conf.keepalive_version_channel = CHANNEL_CLASS
    build_step()

    channel_traffic.hear(VERSION)

    assert consumer.cancelled_queues == []


def test_in_ecs_in_dry_run_a_worker_that_hears_another_version_keeps_taking_jobs(
    worker: FakeWorker,
    build_step: BuildStep,
    consumer: FakeConsumer,
    channel_traffic: ChannelTraffic,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    monkeypatch.setenv("GIT_COMMIT", VERSION)
    worker.app.conf.keepalive_version_channel = CHANNEL_CLASS
    worker.app.conf.keepalive_dry_run = True
    build_step()

    channel_traffic.hear(OTHER_VERSION)

    assert consumer.cancelled_queues == []


def test_in_ecs_in_dry_run_a_worker_that_hears_another_version_says_it_would_drain(
    worker: FakeWorker,
    build_step: BuildStep,
    channel_traffic: ChannelTraffic,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    monkeypatch.setenv("GIT_COMMIT", VERSION)
    worker.app.conf.keepalive_version_channel = CHANNEL_CLASS
    worker.app.conf.keepalive_dry_run = True
    build_step()
    caplog.clear()

    channel_traffic.hear(OTHER_VERSION)

    assert caplog.messages == [WOULD_DRAIN_MESSAGE]


def test_in_ecs_a_worker_whose_drain_policy_says_no_keeps_taking_jobs(
    worker: FakeWorker,
    build_step: BuildStep,
    consumer: FakeConsumer,
    channel_traffic: ChannelTraffic,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    monkeypatch.setenv("GIT_COMMIT", VERSION)
    worker.app.conf.keepalive_version_channel = CHANNEL_CLASS
    worker.app.conf.keepalive_drain_policy = NEVER_DRAIN_POLICY
    build_step()

    channel_traffic.hear(OTHER_VERSION)

    assert consumer.cancelled_queues == []
