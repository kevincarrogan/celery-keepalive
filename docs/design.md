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

Each job protects the task for itself, using Celery's job signals:

- When a job starts (`task_prerun`), the bootstep protects the task for the
  protection period, then starts a background thread for that job.
- Every check interval, the thread renews the protection.
- When the job finishes (`task_postrun`), its thread stops. Each running job
  has its own thread and its own "finished" flag, keyed by the id Celery
  gives the job, so overlapping jobs don't stop each other's renewals.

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
