import json
import subprocess
import time
import urllib.request
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import NamedTuple
from typing import Protocol

import docker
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


class TimedJob(NamedTuple):
    """The files a timed job writes: its first step, and its last.

    The finished-file holds the version of the worker that ran the job.
    """

    started_file: Path
    finished_file: Path


class RunTimedJob(Protocol):
    def __call__(self, seconds: float = 0) -> TimedJob: ...


@pytest.fixture
def run_timed_job(send_job: SendJob, job_output_dir: Path) -> RunTimedJob:
    """Sends the worker a timed job that runs for the given seconds."""

    def run(seconds: float = 0) -> TimedJob:
        job_id = uuid.uuid4().hex
        job = TimedJob(
            started_file=job_output_dir / f"{job_id}-started",
            finished_file=job_output_dir / f"{job_id}-finished",
        )
        send_job("timed_job", job.started_file.name, job.finished_file.name, seconds)
        return job

    return run


class RunHangingJob(Protocol):
    def __call__(self) -> None: ...


@pytest.fixture
def run_hanging_job(send_job: SendJob) -> RunHangingJob:
    """Sends the worker a job that hangs until Celery kills it."""

    def run() -> None:
        send_job("hanging_job")

    return run


@pytest.fixture
def agent_admin_url(stack: DockerCompose) -> str:
    """Where WireMock, playing the agent, answers questions about itself."""
    host, port = stack.get_service_host_and_port("wiremock", 8080)
    return f"http://{host}:{port}/__admin"


class ProtectionState(Protocol):
    def __call__(self) -> str: ...


@pytest.fixture
def protection_state(agent_admin_url: str) -> ProtectionState:
    """What the agent holds for the task, as WireMock's scenario state."""

    def read() -> str:
        with urllib.request.urlopen(f"{agent_admin_url}/scenarios") as response:
            (scenario,) = json.load(response)["scenarios"]
        return str(scenario["state"])

    return read


# How long ECS gives a task to stop after SIGTERM before it sends SIGKILL.
STOP_TIMEOUT_SECONDS = 5


class ScaleIn(Protocol):
    def __call__(self) -> None: ...


@pytest.fixture
def scale_in(
    stack: DockerCompose,
    worker: str,
    protection_state: ProtectionState,
) -> ScaleIn:
    """Plays ECS scaling in the worker's task.

    ECS never stops a protected task. Any other it stops with SIGTERM, then
    SIGKILL once the stop timeout runs out.
    """

    def scale() -> None:
        if protection_state() == "protected":
            return
        container_id = stack.get_container(worker).ID
        assert container_id is not None
        docker.from_env().containers.get(container_id).stop(
            timeout=STOP_TIMEOUT_SECONDS,
        )

    return scale


class DeployNewVersion(Protocol):
    def __call__(self) -> None: ...


@pytest.fixture
def deploy_new_version(stack: DockerCompose) -> Iterator[DeployNewVersion]:
    """Starts the new version's worker, as a deployment would, and waits
    until it is ready. Removes it again afterwards, since it sits outside
    the stack's default services."""
    compose = [*stack.docker_compose_command(), "--profile", "deployment"]

    def run(*args: str) -> None:
        subprocess.run(
            [*compose, *args],
            cwd=Path(__file__).parent,
            check=True,
            capture_output=True,
        )

    def deploy() -> None:
        run("up", "--detach", "new-worker")
        wait_for(lambda: " ready." in stack.get_logs("new-worker")[0])

    yield deploy
    run("rm", "--stop", "--force", "new-worker")
