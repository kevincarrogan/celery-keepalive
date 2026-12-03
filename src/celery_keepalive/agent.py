"""The ECS agent in each task, which protects the task from scale-in."""

import json
import logging
import urllib.request

from pydantic import BaseModel
from pydantic import ConfigDict
from pydantic import ValidationError
from pydantic.alias_generators import to_pascal

logger = logging.getLogger(__name__)

# How long a call to the agent may take before it is given up on, so an agent
# that never answers can't hold up a job.
AGENT_TIMEOUT_SECONDS = 2


class EcsAgent:
    """Asks the task's ECS agent to protect the task."""

    def __init__(self, agent_uri: str, protection_minutes: int) -> None:
        self._protection_url = f"{agent_uri}/task-protection/v1/state"
        self._protection_minutes = protection_minutes

    def protect(self, task_id: str) -> None:
        """Protects the task for the next protection_minutes, for the job, or
        raises ProtectionFailed."""
        body = {
            "ProtectionEnabled": True,
            "ExpiresInMinutes": self._protection_minutes,
        }
        request = urllib.request.Request(
            self._protection_url,
            data=json.dumps(body).encode(),
            headers={"Content-Type": "application/json"},
            method="PUT",
        )

        try:
            with urllib.request.urlopen(
                request,
                timeout=AGENT_TIMEOUT_SECONDS,
            ) as response:
                reply_json = response.read()
        except OSError as error:
            raise ProtectionFailed(str(error)) from error

        try:
            reply = ProtectionReply.model_validate_json(reply_json)
        except ValidationError as error:
            raise ProtectionFailed("the agent's reply was not understood") from error
        reply.raise_for_reported_problem()
        logger.debug(
            "celery-keepalive protected the task for %d minutes, for job %s",
            self._protection_minutes,
            task_id,
        )


class DryRunAgent:
    """Stands in for EcsAgent in dry run: protects nothing, and logs what it
    would have done."""

    def __init__(self, protection_minutes: int) -> None:
        self._protection_minutes = protection_minutes

    def protect(self, task_id: str) -> None:
        """Leaves the task as it is."""
        logger.debug(
            "celery-keepalive would protect the task for %d minutes, for job %s",
            self._protection_minutes,
            task_id,
        )


class ProtectionFailed(Exception):
    """The task is not protected: the agent couldn't be reached, or answered
    but not to say the task is protected."""


class AgentFailure(BaseModel):
    """ECS refused to protect the task, as the agent reports it."""

    model_config = ConfigDict(alias_generator=to_pascal)

    reason: str
    detail: str


class AgentError(BaseModel):
    """The agent couldn't ask ECS to protect the task, as it reports it."""

    model_config = ConfigDict(alias_generator=to_pascal)

    code: str
    message: str


class ProtectionReply(BaseModel):
    """The agent's reply to a request to protect the task."""

    failure: AgentFailure | None = None
    error: AgentError | None = None

    def raise_for_reported_problem(self) -> None:
        """The agent reports a problem as a "failure" or an "error"."""
        if self.failure is not None:
            raise ProtectionFailed(f"{self.failure.reason}: {self.failure.detail}")
        if self.error is not None:
            raise ProtectionFailed(f"{self.error.code}: {self.error.message}")
