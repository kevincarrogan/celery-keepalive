import logging

import pytest
from celery.signals import task_prerun
from pytest_httpserver import HTTPServer

from celery_keepalive import DEFAULT_PROTECTION_MINUTES
from celery_keepalive import KeepaliveStep

DISABLED_MESSAGE = "celery-keepalive disabled: ECS_AGENT_URI is not set"

AGENT_HOST = "127.0.0.1"
AGENT_PORT = 8001
ECS_AGENT_URI = f"http://{AGENT_HOST}:{AGENT_PORT}"

PROTECTION_PATH = "/task-protection/v1/state"


@pytest.fixture(scope="session")
def httpserver_listen_address() -> tuple[str, int]:
    """The fake agent listens at ECS_AGENT_URI."""
    return (AGENT_HOST, AGENT_PORT)


def test_outside_ecs_the_step_logs_once_that_it_is_disabled(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)
    KeepaliveStep()

    assert caplog.messages == [DISABLED_MESSAGE]


def test_in_ecs_the_step_logs_nothing(
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    caplog.set_level(logging.INFO)
    monkeypatch.setenv("ECS_AGENT_URI", "http://ecs-agent")

    KeepaliveStep()

    assert caplog.messages == []


def test_in_ecs_a_starting_job_protects_the_task_for_the_default_period(
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    httpserver.expect_request(PROTECTION_PATH, method="PUT").respond_with_json({})
    monkeypatch.setenv("ECS_AGENT_URI", ECS_AGENT_URI)
    # Kept alive, as the worker keeps its steps.
    step = KeepaliveStep()  # noqa: F841

    task_prerun.send(sender=None)

    requests = [(request.path, request.json) for request, _ in httpserver.log]
    assert requests == [
        (
            PROTECTION_PATH,
            {"ProtectionEnabled": True, "ExpiresInMinutes": DEFAULT_PROTECTION_MINUTES},
        ),
    ]
