"""Putting a task on a worker's queue from the api."""

import asyncio
from functools import lru_cache
from typing import Any

from celery import Celery

from ccdexplorer.env import REDIS_URL


@lru_cache(maxsize=1)
def celery_producer() -> Celery:
    """A bare producer on the workers' broker.

    Not ccdexplorer.celery_app: importing that initialises Sentry with the
    workers' DSN, which would take over this process's own Sentry client.
    Sending needs only the broker and the serializer.
    """
    return Celery("ccd", broker=REDIS_URL, task_serializer="json")


async def send_task(name: str, kwargs: dict[str, Any], queue: str) -> None:
    """send_task blocks on the broker, so it runs off the event loop."""
    await asyncio.to_thread(celery_producer().send_task, name, kwargs=kwargs, queue=queue)
