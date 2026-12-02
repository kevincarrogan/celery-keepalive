import logging
from dataclasses import dataclass

import pytest
from celery import Celery
from celery.signals import task_prerun
from pytest_httpserver import HTTPServer

from celery_keepalive import DEFAULT_PROTECTION_MINUTES
from celery_keepalive import KeepaliveStep

DISABLED_MESSAGE = "celery-keepalive disabled: ECS_AGENT_URI is not set"

AGENT_HOST = "127.0.0.1"
AGENT_PORT = 8001
ECS_AGENT_URI = f"http://{AGENT_HOST}:{AGENT_PORT}"

PROTECTION_PATH = "/task-protection/v1/state"

# Any period other than the default, so the test shows the setting is used.
CONFIGURED_PROTECTION_MINUTES = DEFAULT_PROTECTION_MINUTES + 3


@dataclass(frozen=True)
class FakeWorker:
    """Stands in for the worker Celery builds the step with.

    The step reads its settings from the worker's Celery app config.
    """

    app: Celery


@pytest.fixture
def worker() -> FakeWorker:
    """A worker whose app has the default config, unless a test sets more."""
    return FakeWorker(app=Celery())


@pytest.fixture(scope="session")
def httpserver_listen_address() -> tuple[str, int]:
    """The fake agent listens at ECS_AGENT_URI."""
    return (AGENT_HOST, AGENT_PORT)


def test_outside_ecs_the_step_logs_once_that_it_is_disabled(
    worker: FakeWorker,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)

    KeepaliveStep(worker)

    assert caplog.messages == [DISABLED_MESSAGE]


def test_in_ecs_the_step_logs_nothing(
    worker: FakeWorker,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    caplog.set_level(logging.INFO)
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")

    KeepaliveStep(worker)

    assert caplog.messages == []


def test_in_ecs_a_starting_job_protects_the_task_for_the_default_period(
    worker: FakeWorker,
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    httpserver.expect_request(PROTECTION_PATH, method="PUT").respond_with_json({})
    monkeypatch.setenv("ECS_AGENT_URI", ECS_AGENT_URI)
    # Kept alive, as the worker keeps its steps.
    step = KeepaliveStep(worker)  # noqa: F841

    task_prerun.send(sender=None)

    requests = [(request.path, request.json) for request, _ in httpserver.log]
    assert requests == [
        (
            PROTECTION_PATH,
            {"ProtectionEnabled": True, "ExpiresInMinutes": DEFAULT_PROTECTION_MINUTES},
        ),
    ]


def test_in_ecs_a_starting_job_protects_the_task_for_the_configured_period(
    worker: FakeWorker,
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    httpserver.expect_request(PROTECTION_PATH, method="PUT").respond_with_json({})
    monkeypatch.setenv("ECS_AGENT_URI", ECS_AGENT_URI)
    worker.app.conf.keepalive_protection_minutes = CONFIGURED_PROTECTION_MINUTES
    # Kept alive, as the worker keeps its steps.
    step = KeepaliveStep(worker)  # noqa: F841

    task_prerun.send(sender=None)

    requests = [(request.path, request.json) for request, _ in httpserver.log]
    assert requests == [
        (
            PROTECTION_PATH,
            {
                "ProtectionEnabled": True,
                "ExpiresInMinutes": CONFIGURED_PROTECTION_MINUTES,
            },
        ),
    ]
