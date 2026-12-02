# Design

How celery-keepalive works under the hood. For what it solves and how to use
it, see the [README](../README.md).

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

A Celery worker bootstep checks the worker in its main process, once every
check interval. On each check:

- If the worker is busy, it protects the task for the protection period.
- If it is idle, it does nothing.

The check interval is shorter than the protection period, so protection is
renewed before it expires. Once the worker goes idle, or hangs or dies, it
stops renewing, and protection lapses on its own.

The worker never removes protection itself, because protection belongs to
the ECS task, not the worker, and the last call wins. If a task runs several
workers, an idle one removing protection would leave a busy one unprotected.
Letting protection lapse keeps the task protected while any worker is busy,
with no coordination between them. The cost is that an idle task stays
protected for up to one protection period, so that period is kept short.

The ECS-specific code is a small adapter behind an interface, so the rest of
the library doesn't depend on ECS.

```mermaid
sequenceDiagram
    participant Broker as Broker
    participant Main as Worker main process<br/>(bootstep timer)
    participant Pool as Worker pool<br/>(runs jobs)
    participant Agent as ECS agent<br/>(in the task)
    participant ECS as ECS service

    Broker->>Pool: Deliver job
    Main->>Main: Tick: busy
    Main->>Agent: Protect
    Note over ECS: Scales in, skips this protected task
    Main->>Main: Tick: still busy
    Main->>Agent: Protect again (resets expiry)
    Pool->>Broker: Job done, acknowledge
    Main->>Main: Tick: idle, does nothing
    Note over Agent: Protection lapses
    ECS->>Main: Scales in: SIGTERM, warm shutdown
```

## Deployments

Protection alone stops a deployment from killing jobs, but it can also stop
the deployment from finishing. A worker on the old version keeps taking new
jobs from the queue, so while there is steady work it never goes idle, its
protection never lapses, and it is never replaced.

Old workers notice that a new version is out and drain, using only the
Celery broker:

1. Each worker knows the version it is running, from `keepalive_version`
   (the `GIT_COMMIT` environment variable by default).
2. When a worker starts, it broadcasts its version to the other workers
   through Celery's remote control.
3. A worker that hears a version different from its own cancels its queue
   consumers, so it takes no new jobs.
4. It finishes the jobs it already has. Their renewals stop and its
   protection lapses. ECS then replaces it with a worker on the new version.

The most recently started version wins, so a rollback drains the newer
workers the same way. No deploy pipeline step or AWS API call is needed.

The catch is a release whose new workers start, announce themselves, then
crash: the old workers have already drained. Jobs wait on the queue until ECS
rolls back or a fixed release is deployed. A later version could wait until
it has heard a new version for a while before draining.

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
