import json
import logging
import os
import urllib.request

from celery import bootsteps
from celery.signals import task_prerun

logger = logging.getLogger(__name__)

DEFAULT_PROTECTION_MINUTES = 2


class KeepaliveStep(bootsteps.Step):
    """Keeps ECS from stopping the worker's task while it is running a job."""

    def __init__(self, *args: object, **kwargs: object) -> None:
        agent_uri = os.environ.get("ECS_AGENT_URI")
        if agent_uri is None:
            logger.info("celery-keepalive disabled: ECS_AGENT_URI is not set")
            return
        self._protection_url = f"{agent_uri}/task-protection/v1/state"
        task_prerun.connect(self._protect)

    def _protect(self, **kwargs: object) -> None:
        body = {
            "ProtectionEnabled": True,
            "ExpiresInMinutes": DEFAULT_PROTECTION_MINUTES,
        }
        request = urllib.request.Request(
            self._protection_url,
            data=json.dumps(body).encode(),
            headers={"Content-Type": "application/json"},
            method="PUT",
        )
        with urllib.request.urlopen(request):
            pass
