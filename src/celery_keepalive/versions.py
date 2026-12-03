"""Functions that work out a worker's version, for keepalive_version."""

import os


def from_git_commit() -> str | None:
    """The GIT_COMMIT environment variable, if it is set."""
    return os.environ.get("GIT_COMMIT")
