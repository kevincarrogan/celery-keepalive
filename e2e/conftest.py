import json
import time
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Protocol

import pytest
from testcontainers.compose import DockerCompose


@pytest.fixture
def job_output_dir(tmp_path: Path) -> Path:
    """The folder the workers' jobs write to, shared with the host."""
    directory = tmp_path / "job-output"
    directory.mkdir()
    return directory


@pytest.fixture
def compose_env_file(tmp_path: Path, job_output_dir: Path) -> Path:
    """The variables compose.yml fills in."""
    env_file = tmp_path / "compose.env"
    env_file.write_text(f"JOB_OUTPUT_DIR={job_output_dir}\n")
    return env_file


@pytest.fixture
def stack(compose_env_file: Path) -> Iterator[DockerCompose]:
    with DockerCompose(
        Path(__file__).parent,
        build=True,
        env_file=str(compose_env_file),
    ) as compose:
        yield compose
        print(compose.get_logs()[0])


class WorkerLogs(Protocol):
    def __call__(self) -> str: ...


@pytest.fixture
def worker_logs(stack: DockerCompose, worker: str) -> WorkerLogs:
    """Reads the worker's logs so far."""

    def read() -> str:
        return stack.get_logs(worker)[0]

    return read


class Condition(Protocol):
    def __call__(self) -> bool: ...


def wait_for(condition: Condition, timeout_seconds: float = 60) -> None:
    deadline = time.monotonic() + timeout_seconds
    while not condition():
        if time.monotonic() > deadline:
            raise TimeoutError("condition not met in time")
        time.sleep(0.5)


class SendJob(Protocol):
    def __call__(self, task: str, *args: object) -> None: ...


@pytest.fixture
def send_job(stack: DockerCompose, worker: str) -> SendJob:
    """Sends the worker a job: one of the tasks in app.py, with its arguments."""

    def send(task: str, *args: object) -> None:
        stack.exec_in_container(
            [
                "celery",
                "--app",
                "app",
                "call",
                f"app.{task}",
                "--args",
                json.dumps(list(args)),
            ],
            service_name=worker,
        )

    return send


class RunTimedJob(Protocol):
    def __call__(self, seconds: float = 0) -> Path: ...


@pytest.fixture
def run_timed_job(send_job: SendJob, job_output_dir: Path) -> RunTimedJob:
    """Sends the worker a timed job that runs for the given seconds.

    Returns the file the job writes as its last step, to show it finished.
    """

    def run(seconds: float = 0) -> Path:
        finished_file = job_output_dir / f"finished-{uuid.uuid4().hex}"
        send_job("timed_job", finished_file.name, seconds)
        return finished_file

    return run


class RunHangingJob(Protocol):
    def __call__(self) -> None: ...


@pytest.fixture
def run_hanging_job(send_job: SendJob) -> RunHangingJob:
    """Sends the worker a job that hangs until Celery kills it."""

    def run() -> None:
        send_job("hanging_job")

    return run
