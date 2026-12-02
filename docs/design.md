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

Old workers notice that a new version is out and drain:

1. Each worker knows the version it is running, read from the version
   variable.
2. The deploy pipeline publishes the version it is rolling out to the version
   store.
3. On each check, the worker compares the two. If they differ, it cancels its
   queue consumers with Celery's own `cancel_task_queue`, so it takes no new
   jobs.
4. It finishes the jobs it already has and goes idle, and its protection
   lapses. ECS then replaces it with a worker on the new version.

```mermaid
sequenceDiagram
    participant Deploy as Deploy pipeline
    participant Store as Version store
    participant Broker as Broker
    participant Main as Old worker main process<br/>(bootstep timer)
    participant Pool as Old worker pool<br/>(runs jobs)
    participant Agent as ECS agent<br/>(in the task)
    participant ECS as ECS service

    Note over Pool: Running a job, task is protected
    Deploy->>Store: Publish new version
    Deploy->>ECS: Start deployment
    Note over ECS: Waits for this protected task
    Main->>Store: Tick: read current version
    Main->>Main: Differs from own version
    Main->>Broker: Cancel queue consumers
    Main->>Agent: Still busy: protect again
    Pool->>Broker: Job done, acknowledge
    Main->>Main: Tick: idle, does nothing
    Note over Agent: Protection lapses
    ECS->>Main: Replaces task: SIGTERM, warm shutdown
```
