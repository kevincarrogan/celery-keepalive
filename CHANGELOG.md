# Changelog

All notable changes to celery-keepalive are recorded here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `celery_keepalive.testing.RunningVersionsContract`: contract tests to
  subclass in your pytest suite, to check a running versions class of your
  own keeps to the contract.

## [0.3.0] - 2026-12-03

### Added

- `keepalive_drain_grace_period`: an old worker drains only once a newer
  version has kept running for this long, 90 seconds by default, so a release
  whose workers crash soon after starting no longer drains the old ones.
- `keepalive_running_versions`, and `RunningVersions`, the contract for
  finding out which versions are running another way, such as from Redis or
  ECS.
- `keepalive_drain_policy`, and `DrainPolicy`, the contract for a policy of
  your own that decides whether the newest running version means a worker
  drains.

### Changed

- Workers drain by asking which versions are running, every check interval,
  instead of announcing their version once as they start. The newest version
  still wins.
- A worker with an unknown `keepalive_` setting, such as a typo, refuses to
  start, with an error naming it.

### Removed

- `keepalive_version_channel`, and `VersionChannel`. A channel of your own
  becomes a `RunningVersions` class.

## [0.2.0] - 2026-12-03

### Added

- Dry run, with `keepalive_dry_run`: the worker protects nothing and drains
  nothing, and logs what it would have done, for trying celery-keepalive out
  in an application you already run.

## [0.1.0] - 2026-12-03

### Added

- `KeepaliveStep`, a Celery bootstep that protects the worker's ECS task from
  scale-in while it runs a job, renewing the protection until the job
  finishes.
- Draining during deployments: a starting worker announces its version, and
  workers on another version stop taking new jobs.
- Settings: `keepalive_protection_minutes`, `keepalive_check_interval`,
  `keepalive_version` and `keepalive_version_channel`. A worker with a setting
  outside its limits refuses to start.
- `VersionChannel`, the contract for a channel of your own, such as one for
  brokers without remote control.
- Logging of start-up, draining and failed protections, with each protection
  and each job's end at debug.

[Unreleased]: https://github.com/kevincarrogan/celery-keepalive/compare/v0.3.0...HEAD
[0.3.0]: https://github.com/kevincarrogan/celery-keepalive/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/kevincarrogan/celery-keepalive/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/kevincarrogan/celery-keepalive/releases/tag/v0.1.0
