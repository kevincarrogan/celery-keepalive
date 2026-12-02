import logging
import os

from celery import bootsteps

logger = logging.getLogger(__name__)


class KeepaliveStep(bootsteps.Step):
    """Keeps ECS from stopping the worker's task while it is running a job."""

    def __init__(self, *args: object, **kwargs: object) -> None:
        if "ECS_AGENT_URI" not in os.environ:
            logger.info("celery-keepalive disabled: ECS_AGENT_URI is not set")
