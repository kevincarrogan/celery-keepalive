import json
import time
from collections.abc import Callable
from collections.abc import Iterator
from pathlib import Path

import pytest
from testcontainers.compose import DockerCompose


@pytest.fixture
def stack(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[DockerCompose]:
    """The Compose stack, with jobs writing their output to tmp_path."""
    monkeypatch.setenv("JOB_OUTPUT_DIR", str(tmp_path))
    with DockerCompose(Path(__file__).parent, build=True) as compose:
        yield compose
        print(compose.get_logs()[0])


def worker_logs(stack: DockerCompose, worker: str) -> str:
    return stack.get_logs(worker)[0]


def wait_for(condition: Callable[[], bool], timeout_seconds: float = 60) -> None:
    deadline = time.monotonic() + timeout_seconds
    while not condition():
        if time.monotonic() > deadline:
            raise TimeoutError("condition not met in time")
        time.sleep(0.5)


def run_job(stack: DockerCompose, worker: str, name: str) -> None:
    stack.exec_in_container(
        ["celery", "--app", "app", "call", "app.job", "--args", json.dumps([name])],
        service_name=worker,
    )
