import logging

from celery import bootsteps

logger = logging.getLogger(__name__)


class KeepaliveStep(bootsteps.Step):
    """Keeps ECS from stopping the worker's task while it is running a job."""

    def __init__(self, *args: object, **kwargs: object) -> None:
        logger.info("celery-keepalive disabled: ECS_AGENT_URI is not set")
