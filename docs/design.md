# Design

How celery-keepalive works under the hood, and how to debug it. For what it
solves and how to use it, see the [README](../README.md).

## The parts

| Part              | Module        | What it does                                                                        |
| ----------------- | ------------- | ----------------------------------------------------------------------------------- |
| `KeepaliveStep`   | `bootstep.py` | The Celery bootstep. Reads the settings, decides whether to run, wires up the rest. |
| `EcsAgent`        | `agent.py`    | Asks the task's ECS agent to protect the task.                                      |
| `DryRunAgent`     | `agent.py`    | Stands in for `EcsAgent` in dry run: logs what it would protect.                    |
| `JobRenewals`     | `renewals.py` | Protects the task as each job starts, and renews it until the job finishes.         |
| `Draining`        | `draining.py` | Announces the worker's version, and drains it when it hears another.                |
| `AnyOtherVersion` | `draining.py` | The default drain policy: drains on any version but the worker's own.               |
| `WorkerDrainer`   | `draining.py` | Stops the worker's consumer taking new jobs.                                        |
| `DryRunDrainer`   | `draining.py` | Stands in for `WorkerDrainer` in dry run: logs that it would drain.                 |
| A version channel | `channels.py` | Carries versions between workers. The default uses Celery's remote control.         |

Celery builds the step once per worker, as the worker starts. If
`ECS_AGENT_URI` isn't set, the step logs that it is disabled and builds
nothing else. Otherwise it builds `JobRenewals` around an `EcsAgent`, connects
it to Celery's `task_prerun` and `task_postrun` signals, and, if the worker
has a version, builds and starts `Draining` with a `WorkerDrainer`. In dry
run, it uses `DryRunAgent` and `DryRunDrainer` instead.

## Task protection

ECS has [task scale-in protection][protection]: a protected task is not chosen
when the service scales in, and a deployment waits for it to become
unprotected before replacing it. A task turns protection on or off by calling
the ECS agent's endpoint, which ECS provides and which this library does not
change:

```
PUT $ECS_AGENT_URI/task-protection/v1/state
{"ProtectionEnabled": true, "ExpiresInMinutes": <protection period>}
```

Each call resets the expiry rather than adding to it.

[protection]: https://docs.aws.amazon.com/AmazonECS/latest/developerguide/task-scale-in-protection.html

## Scale-in

Each job protects the task for itself, using Celery's job signals:

- When a job starts (`task_prerun`), the bootstep protects the task for the
  protection period, then starts a background thread for that job.
- Every check interval, the thread renews the protection.
- When the job finishes (`task_postrun`), its thread stops. Each running job
  has its own thread and its own "finished" flag, keyed by the id Celery
  gives the job, so overlapping jobs don't stop each other's renewals.

### Threads

A job's renewals run on a thread of their own, because the job itself is busy
running your code. The thread is a daemon thread, so it never keeps the
process alive, and it spends nearly all its time waiting on the job's
"finished" flag (a `threading.Event`) with the check interval as a timeout.
The wait ends one of two ways:

- **The interval runs out:** the thread renews the protection, then waits
  again.
- **The job finishes:** `task_postrun` sets the flag, the wait returns at
  once, and the thread ends without renewing again.

Celery sends the job signals in the process that runs the job, so the thread
lives there too:

- **prefork** (Celery's default): each pool process has its own job
  renewals and threads. The step connects the signals in the main worker
  process before the pool processes start, so each one inherits them.
- **threads:** jobs share one process, and so one `JobRenewals`, which keeps
  each job's flag apart by its task id.
- **gevent and eventlet** aren't tested yet.

A pool process that exits, for example after `worker_max_tasks_per_child`
jobs, takes its threads with it.

The check interval is shorter than the protection period, so protection is
renewed before it expires. Once the last job finishes, renewals stop and
protection lapses on its own.

Nothing removes protection, because protection belongs to the ECS task, not
to a job or a worker, and the last call wins. If a task runs several jobs or
workers, one removing protection would leave another unprotected. Each call
sets the expiry to the same distance ahead, so no job can shorten another's
protection, and letting it lapse needs no coordination. The cost is that an
idle task stays protected for up to one protection period, so that period is
kept short.

### When things go wrong

- **A job hangs:** its thread keeps renewing for as long as the job runs, so
  the bootstep relies on Celery's `task_time_limit`. Celery kills a job that
  runs past it, and the job's thread dies with the process.
- **The worker dies:** its threads die with it, and protection lapses.
- **The agent fails or goes quiet:** each call gives up after a couple of
  seconds and logs a warning. The job runs regardless, and the next renewal
  tries again.
- **The worker stops:** the bootstep's `stop` hook stops it protecting new
  jobs. Jobs still running, as in a warm shutdown, keep renewing until they
  finish.

```mermaid
sequenceDiagram
    participant Broker as Broker
    participant Job as Job<br/>(in the worker pool)
    participant Thread as Job's renewal thread
    participant Agent as ECS agent<br/>(in the task)
    participant ECS as ECS service

    Broker->>Job: Deliver job
    Job->>Agent: Starts: protect
    Job->>Thread: Start renewing
    Note over ECS: Scales in, skips this protected task
    Thread->>Agent: Check interval: protect again (resets expiry)
    Job->>Thread: Finished: stop renewing
    Job->>Broker: Acknowledge
    Note over Agent: No more renewals, protection lapses
    ECS->>Job: Scales in: SIGTERM, warm shutdown
```

## Deployments

Protection alone stops a deployment from killing jobs, but it can also stop
the deployment from finishing. A worker on the old version keeps taking new
jobs from the queue, and each one protects its task again, so while there is
steady work its protection never lapses and it is never replaced.

Old workers notice that a new version is out and drain, using only the
Celery broker:

1. Each worker knows the version it is running, from `keepalive_version`
   (a function returning the `GIT_COMMIT` environment variable by default).
2. When a worker starts, it broadcasts its version to the other workers
   through Celery's remote control.
3. A worker that hears a version different from its own (with the default
   drain policy) cancels its queue consumers, so it takes no new jobs. The
   cancelling is handed to the consumer's own event loop with `call_soon`,
   since a channel of your own may hear versions on another thread.
4. It finishes the jobs it already has. Their renewals stop and its
   protection lapses. ECS then replaces it with a worker on the new version.

Versions travel through a channel (`keepalive_version_channel`). The default,
`RemoteControlChannel`, broadcasts a `keepalive_version_announced` remote
control command. A worker's consumer runs that command in the main worker
process, which sends Celery's `version_heard` signal to the listening
`Draining`. A channel of your own replaces only this part.

`Draining` asks the drain policy (`keepalive_drain_policy`) whether each
version it hears means the worker should drain. The default,
`AnyOtherVersion`, says yes to any version but the worker's own. A policy of
your own replaces only that decision: the drainer still does the draining.

The most recently started version wins, so a rollback drains the newer
workers the same way. No deploy pipeline step or AWS API call is needed.

The catch is a release whose new workers start, announce themselves, then
crash: the old workers have already drained. Jobs wait on the queue until ECS
rolls back or a fixed release is deployed.

Waiting to drain until the new version has been heard for a while would need
workers to keep announcing, and then each worker hears every other version,
old as well as new. Telling newer from older would turn announcements into a
record of which versions are running, which is a different design from the
one-off announcements here.

Not yet checked: whether an ECS circuit breaker rollback replaces the old
workers that drained, or keeps them. A drained worker never takes jobs again,
so if ECS keeps them, jobs wait until the next deployment.

```mermaid
sequenceDiagram
    participant New as New worker
    participant Broker as Broker
    participant Old as Old worker
    participant Agent as ECS agent<br/>(in the old task)
    participant ECS as ECS service

    Note over Old: Running a job, task is protected
    ECS->>New: Deployment starts a new task
    New->>Broker: Broadcast own version
    Broker->>Old: New version announced
    Old->>Broker: Cancel queue consumers
    Old->>Agent: Job still running: renew protection
    Old->>Broker: Job done, acknowledge
    Note over Agent: No more renewals, protection lapses
    ECS->>Old: Replaces task: SIGTERM, warm shutdown
```

## Debugging

celery-keepalive logs under `celery_keepalive`. Start-up and draining are at
info, each protection and each job's end at debug, and failures as warnings.
To see the debug lines, run the worker with `--loglevel=DEBUG`, or set the
`celery_keepalive` logger to `DEBUG` in your logging config.

What each line means:

- **`celery-keepalive disabled: ECS_AGENT_URI is not set`:** the worker isn't
  in ECS, as far as it can tell, so nothing is protected. In ECS, ECS sets
  `ECS_AGENT_URI` itself.
- **`celery-keepalive enabled: protecting for … minutes, renewing every …
  seconds, as version …`:** the settings the worker runs with. "With no
  version" means it neither announces itself nor drains.
- **`protected the task for … minutes, for job …`** (debug): a protection,
  first or renewal, that the agent accepted.
- **`stopped renewing for job …`** (debug): the job finished. The task stays
  protected until its last protection runs out, within one protection period,
  unless another job renews it.
- **`would protect the task for … minutes, for job …`** (debug): dry run's
  stand-in for a protection. Nothing was sent to the agent.
- **`could not protect the task for job …: …`** (warning): the job runs
  regardless, and the next check tries again. The reason comes from the
  agent: `AccessDeniedException` means the task role lacks
  `ecs:UpdateTaskProtection`, and `TASK_NOT_VALID` means the task isn't part
  of a service.
- **`draining: heard version …, and this worker is version …`:** the worker
  takes no new jobs, finishes the ones it has, and waits to be replaced.
- **`would drain: heard version …, and this worker is version …`:** dry run's
  stand-in for draining. The worker keeps taking jobs.

Common puzzles:

- **A task stays protected with no jobs running:** for up to the protection
  period after the last job, that's expected. Longer means a job is still
  running, perhaps hung: look for its `protected the task` lines, and set
  Celery's `task_time_limit`.
- **Old workers never drain:** check both versions in their `enabled` lines.
  Workers with no version, or the same version, don't drain. With the default
  channel, the broker must support remote control: Amazon SQS doesn't.
- **Workers drain when they shouldn't:** every worker that starts announces
  its version, so a worker on another version, such as one started by hand
  against the same broker, drains the rest.
