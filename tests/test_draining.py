"""During a deployment, workers tell each other their versions so old ones drain."""

import logging
import sys
import time
from collections.abc import Callable
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Any

import pytest
import time_machine
from celery import Celery
from celery.app.control import Control
from celery.worker.control import Panel

from celery_keepalive.settings import DEFAULT_CHECK_INTERVAL_SECONDS
from celery_keepalive.settings import DEFAULT_DRAIN_GRACE_PERIOD_SECONDS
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

# Where the config finds a drain policy that always drains: YesToEvery, below.
YES_TO_EVERY_POLICY = "tests.test_draining.YesToEvery"

# Where the config finds the fake running versions, which the
# versions_running fixture puts in this module.
RUNNING_VERSIONS_CLASS = "tests.test_draining.FakeRunningVersions"

# The default grace period, which a newer version must run for.
GRACE_PERIOD = timedelta(seconds=DEFAULT_DRAIN_GRACE_PERIOD_SECONDS)

# Short, so the worker checks several times in a fraction of a second.
CHECK_INTERVAL_SECONDS = 0.05

# How long the test waits for the worker to drain.
DRAIN_TIMEOUT_SECONDS = 5

# Long enough for the worker to check several times.
SEVERAL_CHECKS_SECONDS = CHECK_INTERVAL_SECONDS * 5

# The default running versions, which asks the workers over remote control.
REMOTE_CONTROL_VERSIONS_CLASS = (
    "celery_keepalive.running_versions.RemoteControlVersions"
)

# When the worker starts, for tests that need to know it.
WORKER_STARTED_AT = datetime(2026, 12, 3, 9, 30, tzinfo=UTC)

# The remote control command that asks a worker its version.
RUNNING_VERSION_REQUESTED = "keepalive_running_version"

# Why the fake running versions can't find out what is running.
UNREACHABLE_REASON = "the store is down"

# What a worker logs when a check fails for UNREACHABLE_REASON.
CHECK_FAILED_MESSAGE = (
    "celery-keepalive could not check which versions are running, and will "
    f"try again: {UNREACHABLE_REASON}"
)

# What kombu replies for a worker without celery-keepalive, which doesn't know
# the command.
UNKNOWN_COMMAND_REPLY = {"error": f"KeyError('{RUNNING_VERSION_REQUESTED}')"}

# The command workers broadcast to announce their version to each other.
VERSION_ANNOUNCED = "keepalive_version_announced"


def release_from_image() -> str:
    """Stands in for a project's own way of working out its version."""
    return CONFIGURED_VERSION


class YesToEvery:
    """Stands in for a project's own drain policy, which says yes to every
    version, even the worker's own."""

    def __init__(self, app: Celery) -> None:
        pass

    def should_drain(self, heard_version: str, version: str) -> bool:
        return True


class NeverDrain:
    """Stands in for a project's own drain policy, which says no to every
    version."""

    def __init__(self, app: Celery) -> None:
        pass

    def should_drain(self, heard_version: str, version: str) -> bool:
        return False


class FakeRemoteControl(Control):
    """Stands in for Celery's remote control: records broadcasts, sends none,
    and answers each with the workers' replies a test sets."""

    def __init__(self, app: Celery) -> None:
        super().__init__(app)
        self._broadcasts: list[tuple[str, dict[str, Any]]] = []
        self._replies: list[dict[str, Any]] = []

    @property
    def broadcasts(self) -> list[tuple[str, dict[str, Any]]]:
        return list(self._broadcasts)

    def reply_with(self, replies: list[dict[str, Any]]) -> None:
        """Plays the workers answering, each as {hostname: reply}."""
        self._replies = list(replies)

    def broadcast(
        self,
        command: str,
        arguments: Mapping[str, Any] | None = None,
        *args: Any,
        **kwargs: Any,
    ) -> list[dict[str, Any]]:
        self._broadcasts.append((command, dict(arguments or {})))
        return list(self._replies)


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


class RunningVersionsUnreachable(Exception):
    """Stands in for whatever a project's own running versions raises when it
    can't find out, such as its store being down."""


class VersionsRunning:
    """What the fake running versions says is running, as a test sets it."""

    def __init__(self) -> None:
        self._running: dict[str, datetime] = {}
        self._failures_left = 0

    @property
    def running(self) -> dict[str, datetime]:
        if self._failures_left:
            self._failures_left -= 1
            raise RunningVersionsUnreachable(UNREACHABLE_REASON)
        return dict(self._running)

    def fail_next_check(self) -> None:
        """Plays the next check failing to find out what is running."""
        self._failures_left += 1

    def start(self, version: str, started_at: datetime) -> None:
        """Plays a worker on the version starting at started_at."""
        self._running[version] = started_at


@pytest.fixture
def versions_running(monkeypatch: pytest.MonkeyPatch) -> VersionsRunning:
    """The versions the class RUNNING_VERSIONS_CLASS names says are running."""
    versions = VersionsRunning()

    class FakeRunningVersions:
        """Stands in for a project's own running versions."""

        def __init__(self, app: Celery) -> None:
            pass

        def report(self, version: str, started_at: datetime) -> None:
            pass

        def running(self) -> Mapping[str, datetime]:
            return versions.running

    monkeypatch.setattr(
        sys.modules[__name__],
        "FakeRunningVersions",
        FakeRunningVersions,
        raising=False,
    )
    return versions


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


def test_in_ecs_a_worker_stops_taking_jobs_once_a_newer_version_has_run_for_the_grace_period(
    worker: FakeWorker,
    build_step: BuildStep,
    consumer: FakeConsumer,
    versions_running: VersionsRunning,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    monkeypatch.setenv("GIT_COMMIT", VERSION)
    worker.app.conf.keepalive_running_versions = RUNNING_VERSIONS_CLASS
    worker.app.conf.keepalive_check_interval = CHECK_INTERVAL_SECONDS
    newer_started_at = datetime.now(UTC) - GRACE_PERIOD
    versions_running.start(VERSION, newer_started_at - GRACE_PERIOD)
    versions_running.start(OTHER_VERSION, newer_started_at)

    build_step()
    deadline = time.monotonic() + DRAIN_TIMEOUT_SECONDS
    while consumer.cancelled_queues != QUEUE_NAMES:
        if time.monotonic() > deadline:
            break
        time.sleep(CHECK_INTERVAL_SECONDS)

    assert consumer.cancelled_queues == QUEUE_NAMES


def test_in_ecs_a_worker_keeps_taking_jobs_while_a_newer_version_has_run_for_less_than_the_grace_period(
    worker: FakeWorker,
    build_step: BuildStep,
    consumer: FakeConsumer,
    versions_running: VersionsRunning,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    monkeypatch.setenv("GIT_COMMIT", VERSION)
    worker.app.conf.keepalive_running_versions = RUNNING_VERSIONS_CLASS
    worker.app.conf.keepalive_check_interval = CHECK_INTERVAL_SECONDS
    newer_started_at = datetime.now(UTC)
    versions_running.start(VERSION, newer_started_at - GRACE_PERIOD)
    versions_running.start(OTHER_VERSION, newer_started_at)

    build_step()
    time.sleep(SEVERAL_CHECKS_SECONDS)

    assert consumer.cancelled_queues == []


def test_in_ecs_once_drained_a_worker_drains_no_more(
    worker: FakeWorker,
    build_step: BuildStep,
    consumer: FakeConsumer,
    versions_running: VersionsRunning,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    monkeypatch.setenv("GIT_COMMIT", VERSION)
    worker.app.conf.keepalive_running_versions = RUNNING_VERSIONS_CLASS
    worker.app.conf.keepalive_check_interval = CHECK_INTERVAL_SECONDS
    newer_started_at = datetime.now(UTC) - GRACE_PERIOD
    versions_running.start(VERSION, newer_started_at - GRACE_PERIOD)
    versions_running.start(OTHER_VERSION, newer_started_at)

    build_step()
    time.sleep(SEVERAL_CHECKS_SECONDS)

    assert consumer.cancelled_queues == QUEUE_NAMES


def test_in_ecs_a_worker_keeps_taking_jobs_while_its_own_version_is_the_newest_running(
    worker: FakeWorker,
    build_step: BuildStep,
    consumer: FakeConsumer,
    versions_running: VersionsRunning,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    monkeypatch.setenv("GIT_COMMIT", VERSION)
    worker.app.conf.keepalive_running_versions = RUNNING_VERSIONS_CLASS
    worker.app.conf.keepalive_check_interval = CHECK_INTERVAL_SECONDS
    worker.app.conf.keepalive_drain_policy = YES_TO_EVERY_POLICY
    own_started_at = datetime.now(UTC) - GRACE_PERIOD
    versions_running.start(OTHER_VERSION, own_started_at - GRACE_PERIOD)
    versions_running.start(VERSION, own_started_at)

    build_step()
    time.sleep(SEVERAL_CHECKS_SECONDS)

    assert consumer.cancelled_queues == []


def test_in_ecs_a_worker_keeps_taking_jobs_when_its_drain_policy_says_no_to_the_newest_version(
    worker: FakeWorker,
    build_step: BuildStep,
    consumer: FakeConsumer,
    versions_running: VersionsRunning,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    monkeypatch.setenv("GIT_COMMIT", VERSION)
    worker.app.conf.keepalive_running_versions = RUNNING_VERSIONS_CLASS
    worker.app.conf.keepalive_check_interval = CHECK_INTERVAL_SECONDS
    worker.app.conf.keepalive_drain_policy = NEVER_DRAIN_POLICY
    newer_started_at = datetime.now(UTC) - GRACE_PERIOD
    versions_running.start(VERSION, newer_started_at - GRACE_PERIOD)
    versions_running.start(OTHER_VERSION, newer_started_at)

    build_step()
    time.sleep(SEVERAL_CHECKS_SECONDS)

    assert consumer.cancelled_queues == []


def test_in_ecs_a_worker_answers_a_request_for_its_running_version(
    worker: FakeWorker,
    build_step: BuildStep,
    consumer: FakeConsumer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    monkeypatch.setenv("GIT_COMMIT", VERSION)
    worker.app.conf.keepalive_running_versions = REMOTE_CONTROL_VERSIONS_CLASS
    with time_machine.travel(WORKER_STARTED_AT, tick=False):
        build_step()
    # Celery runs a remote control command by looking it up by name.
    handle_command = Panel.data[RUNNING_VERSION_REQUESTED]

    reply = handle_command(FakeControlState(consumer))

    assert reply == {
        "version": VERSION,
        "started_at": WORKER_STARTED_AT.isoformat(),
    }


def test_in_ecs_a_worker_drains_once_the_earliest_worker_on_a_newer_version_answering_over_remote_control_has_run_for_the_grace_period(
    worker: FakeWorker,
    build_step: BuildStep,
    consumer: FakeConsumer,
    remote_control: FakeRemoteControl,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    monkeypatch.setenv("GIT_COMMIT", VERSION)
    worker.app.conf.keepalive_running_versions = REMOTE_CONTROL_VERSIONS_CLASS
    worker.app.conf.keepalive_check_interval = CHECK_INTERVAL_SECONDS
    earliest_newer_started_at = datetime.now(UTC) - GRACE_PERIOD
    remote_control.reply_with(
        [
            {
                "celery@old": {
                    "version": VERSION,
                    "started_at": (
                        earliest_newer_started_at - GRACE_PERIOD
                    ).isoformat(),
                },
            },
            {
                "celery@new-earliest": {
                    "version": OTHER_VERSION,
                    "started_at": earliest_newer_started_at.isoformat(),
                },
            },
            {
                "celery@new-latest": {
                    "version": OTHER_VERSION,
                    "started_at": datetime.now(UTC).isoformat(),
                },
            },
        ],
    )

    build_step()
    deadline = time.monotonic() + DRAIN_TIMEOUT_SECONDS
    while consumer.cancelled_queues != QUEUE_NAMES:
        if time.monotonic() > deadline:
            break
        time.sleep(CHECK_INTERVAL_SECONDS)

    assert consumer.cancelled_queues == QUEUE_NAMES


def test_in_ecs_a_worker_whose_check_fails_checks_again_at_the_next_interval(
    worker: FakeWorker,
    build_step: BuildStep,
    consumer: FakeConsumer,
    versions_running: VersionsRunning,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    monkeypatch.setenv("GIT_COMMIT", VERSION)
    worker.app.conf.keepalive_running_versions = RUNNING_VERSIONS_CLASS
    worker.app.conf.keepalive_check_interval = CHECK_INTERVAL_SECONDS
    newer_started_at = datetime.now(UTC) - GRACE_PERIOD
    versions_running.start(VERSION, newer_started_at - GRACE_PERIOD)
    versions_running.start(OTHER_VERSION, newer_started_at)
    versions_running.fail_next_check()

    build_step()
    deadline = time.monotonic() + DRAIN_TIMEOUT_SECONDS
    while consumer.cancelled_queues != QUEUE_NAMES:
        if time.monotonic() > deadline:
            break
        time.sleep(CHECK_INTERVAL_SECONDS)

    assert consumer.cancelled_queues == QUEUE_NAMES


def test_in_ecs_a_worker_whose_check_fails_says_so(
    worker: FakeWorker,
    build_step: BuildStep,
    versions_running: VersionsRunning,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING)
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    monkeypatch.setenv("GIT_COMMIT", VERSION)
    worker.app.conf.keepalive_running_versions = RUNNING_VERSIONS_CLASS
    worker.app.conf.keepalive_check_interval = CHECK_INTERVAL_SECONDS
    versions_running.start(VERSION, datetime.now(UTC))
    versions_running.fail_next_check()

    build_step()
    time.sleep(SEVERAL_CHECKS_SECONDS)

    assert caplog.messages == [CHECK_FAILED_MESSAGE]


def test_in_ecs_a_worker_leaves_out_answers_that_are_not_a_running_version(
    worker: FakeWorker,
    build_step: BuildStep,
    consumer: FakeConsumer,
    remote_control: FakeRemoteControl,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    monkeypatch.setenv("GIT_COMMIT", VERSION)
    worker.app.conf.keepalive_running_versions = REMOTE_CONTROL_VERSIONS_CLASS
    worker.app.conf.keepalive_check_interval = CHECK_INTERVAL_SECONDS
    newer_started_at = datetime.now(UTC) - GRACE_PERIOD
    remote_control.reply_with(
        [
            {
                "celery@old": {
                    "version": VERSION,
                    "started_at": (newer_started_at - GRACE_PERIOD).isoformat(),
                },
            },
            {"celery@other-app": UNKNOWN_COMMAND_REPLY},
            {
                "celery@new": {
                    "version": OTHER_VERSION,
                    "started_at": newer_started_at.isoformat(),
                },
            },
        ],
    )

    build_step()
    deadline = time.monotonic() + DRAIN_TIMEOUT_SECONDS
    while consumer.cancelled_queues != QUEUE_NAMES:
        if time.monotonic() > deadline:
            break
        time.sleep(CHECK_INTERVAL_SECONDS)

    assert consumer.cancelled_queues == QUEUE_NAMES


def test_in_ecs_a_worker_with_no_version_answers_a_request_for_its_running_version_with_none(
    worker: FakeWorker,
    build_step: BuildStep,
    consumer: FakeConsumer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")
    worker.app.conf.keepalive_running_versions = REMOTE_CONTROL_VERSIONS_CLASS
    build_step()
    # Celery runs a remote control command by looking it up by name.
    handle_command = Panel.data[RUNNING_VERSION_REQUESTED]

    reply = handle_command(FakeControlState(consumer))

    assert reply == {"version": None}
