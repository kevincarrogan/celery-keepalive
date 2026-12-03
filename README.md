# celery-keepalive

Keeps ECS from stopping a Celery worker while it is running a job.

## Background

If you run Celery workers as an ECS service, ECS stops them when it scales in
or replaces tasks during a deployment, whether or not they have work in
flight.
SIGTERM starts Celery's warm shutdown, but ECS sends SIGKILL after the stop
timeout (at most 120 seconds on Fargate), so long-running jobs are killed.

celery-keepalive uses ECS [task scale-in protection][protection] to stop that:

- **Scale-in:** while a worker is running a job, ECS won't pick its task to
  stop. Shortly after the worker goes idle, ECS can stop it as normal.
- **Deployments:** workers on the old version stop taking new jobs, finish the
  ones they have, and are then replaced.
- **Failure:** if a worker dies, or a job hangs past its
  [time limit](#recommended-celery-settings), the protection runs out on its
  own, so a broken worker never blocks scaling or deployments for long.

[docs/design.md](https://github.com/kevincarrogan/celery-keepalive/blob/main/docs/design.md) explains how it works, and
[how to debug it](https://github.com/kevincarrogan/celery-keepalive/blob/main/docs/design.md#debugging).

It is in early development, so its settings and interfaces may still change
before 1.0.

[protection]: https://docs.aws.amazon.com/AmazonECS/latest/developerguide/task-scale-in-protection.html

## Install

```sh
uv add celery-keepalive
```

### Requirements

- Python 3.12 or later
- Celery workers running as ECS tasks, on Fargate or EC2
- A task IAM role that allows `ecs:UpdateTaskProtection`
- For [draining during deployments](#deployments) with the default channel, a
  broker that supports Celery's remote control, such as Redis or RabbitMQ.
  Amazon SQS doesn't, but you can [use another channel](#using-another-channel).

## Usage

Add the bootstep where you create your Celery app. In a Django project that is
usually `proj/celery.py`:

```python
from celery import Celery
from celery_keepalive import KeepaliveStep

app = Celery("myapp")
app.steps["worker"].add(KeepaliveStep)
```

With the default [configuration](#configuration), each job protects its ECS
task for the next 2 minutes as soon as it starts, and renews that every 30
seconds until it finishes. Nothing removes protection: within 2 minutes of
the last job finishing it runs out, and ECS can stop the task as normal.

This also works when a worker runs several jobs at once, or one ECS task runs
several workers: the task stays protected while any job is running.

If the ECS agent fails or doesn't answer within a couple of seconds, the job
runs regardless. The bootstep logs a warning and tries again at the next
renewal.

Outside ECS, such as in local development, the bootstep logs once that it is
disabled and does nothing else. It tells the two apart by whether ECS has set
`ECS_AGENT_URI`.

### Deployments

When a worker starts, it tells the other workers its version over your Celery
broker. A worker that hears a different version stops taking new jobs and
finishes the ones it has. Its protection then runs out, and ECS replaces it.
Whichever version started most recently wins, so a rollback works the same
way.

A worker's version comes from the `GIT_COMMIT` environment variable by
default. A worker with no version neither announces itself nor drains.

To work the version out another way, such as from a file baked into the
image, write a function that returns it, or `None` for no version, and give
its dotted path in `keepalive_version`:

```python
def release_from_image() -> str | None:
    """Called once per worker, as it starts."""
```

```python
app.conf.keepalive_version = "myproject.versions.release_from_image"
```

One catch: if a release's new workers start, announce themselves and then
crash, the old workers have already stopped taking jobs. Jobs wait on the
queue, and nothing is lost, until ECS rolls the deployment back or you deploy
again.

#### Using another channel

Workers announce and hear versions through a channel class. The default,
`celery_keepalive.channels.RemoteControlChannel`, uses Celery's remote
control. To use something else, such as a record in SSM Parameter Store that
workers poll, write a class with these methods and give its dotted path in
`keepalive_version_channel`. Subclassing `VersionChannel` lets your type
checker hold it to the contract:

```python
from collections.abc import Callable

from celery import Celery
from celery_keepalive import VersionChannel


class MyVersionChannel(VersionChannel):
    def __init__(self, app: Celery) -> None:
        """Called once per worker, as it starts."""

    def announce(self, version: str) -> None:
        """Tell the other workers this worker's version."""

    def listen(self, on_version: Callable[[str], None]) -> None:
        """Call on_version with every version heard from now on."""

    def close(self) -> None:
        """Stop listening: the worker is stopping."""
```

```python
app.conf.keepalive_version_channel = "myproject.channels.MyVersionChannel"
```

The channel only carries versions. The drain policy decides whether a version
a worker hears means it should drain.

#### Choosing when to drain

By default, a worker drains on hearing any version but its own. To decide
another way, such as draining only for a newer release, write a class with
these methods and give its dotted path in `keepalive_drain_policy`.
Subclassing `DrainPolicy` lets your type checker hold it to the contract:

```python
from celery import Celery
from celery_keepalive import DrainPolicy


class MyDrainPolicy(DrainPolicy):
    def __init__(self, app: Celery) -> None:
        """Called once per worker, as it starts."""

    def should_drain(self, heard_version: str, version: str) -> bool:
        """Called with each version the worker hears, and its own. True
        drains the worker."""
```

```python
app.conf.keepalive_drain_policy = "myproject.policies.MyDrainPolicy"
```

### Trying it out

To see what celery-keepalive would do in an application you already run,
before it changes anything, turn on dry run:

```python
app.conf.keepalive_dry_run = True
```

The worker then does everything except protect its task and drain. Instead,
it logs what it would have done: `would protect the task` for each protection,
at debug, and `would drain` at info when it hears another version. That shows
that ECS sets `ECS_AGENT_URI`, that your settings and versions are what you
expect, that jobs start and finish protection on your pool, and that versions
cross your broker during a deployment.

Dry run can't show that the task role allows `ecs:UpdateTaskProtection`, or
that ECS holds off. Turning protection on is the low-risk next step: at worst,
a task stays protected for one protection period longer than it needed.

In a deployment, dry run shows each old worker hearing the new version, and
when it would have started draining. It can't show the rest: the old worker
finishing its jobs, its protection lapsing, and only then being replaced,
since nothing is protected and ECS replaces it as it does today. To see that,
deploy with dry run off, in a staging copy of your application first if you
have one.

## Configuration

Settings go in your Celery config, alongside the rest:

```python
app.conf.keepalive_check_interval = 30  # seconds
app.conf.keepalive_protection_minutes = 2
```

| Setting                        | Default                                          | What it does                                                                  |
| ------------------------------ | ------------------------------------------------ | ----------------------------------------------------------------------------- |
| `keepalive_check_interval`     | `30`                                             | Seconds between renewals of a running job's protection.                       |
| `keepalive_drain_policy`       | `celery_keepalive.draining.AnyOtherVersion`      | The class that decides whether a version a worker hears means it drains.      |
| `keepalive_dry_run`            | `False`                                          | Log what the worker would protect and drain, without doing either.            |
| `keepalive_protection_minutes` | `2`                                              | How long each protection lasts, and so how long an idle task stays protected. |
| `keepalive_version`            | `celery_keepalive.versions.from_git_commit`      | The function that returns the worker's version, which it announces on start.  |
| `keepalive_version_channel`    | `celery_keepalive.channels.RemoteControlChannel` | The class workers announce and hear versions through.                         |

`keepalive_protection_minutes` must be a whole number from 1 to 2880 (48
hours), which are ECS's limits, and `keepalive_check_interval` must be shorter
than it. A worker with a setting outside these limits, or with a `keepalive_`
setting it doesn't know, such as a typo, refuses to start, with an error
naming the setting. It checks them outside ECS too, so a bad value shows up in
local development before it reaches a deployment.

## Recommended Celery settings

These aren't required, but they make the most of celery-keepalive:

```python
app.conf.task_acks_late = True
app.conf.worker_prefetch_multiplier = 1
app.conf.task_time_limit = 60 * 60  # seconds; longer than your longest job
```

- **`task_acks_late`:** a job is acknowledged when it finishes, not when it
  starts. If a worker is killed anyway, for example a hung worker whose
  protection ran out, the job goes back on the queue instead of being lost.
  The trade-off is that a job can run twice, so your tasks need to be safe to
  repeat.
- **`worker_prefetch_multiplier = 1`:** a busy worker doesn't hold on to jobs
  it hasn't started, so other workers can run them, and a worker that is
  draining for a deployment has less to finish.
- **`task_time_limit`:** Celery kills a job that runs longer than this. A job
  keeps its task protected for as long as it runs, so without a time limit a
  job that hangs keeps its task protected forever. Set it longer than your
  longest job.

## Contributing

Issues and pull requests are welcome. To set up and run the checks:

```sh
just setup
just check
```

`just check` includes the end-to-end tests, which run a Docker Compose stack,
so it needs Docker running. `just test` runs only the unit tests, without it.

## License

[MIT](https://github.com/kevincarrogan/celery-keepalive/blob/main/LICENSE)
