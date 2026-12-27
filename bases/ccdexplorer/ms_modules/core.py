from __future__ import annotations

import asyncio
import traceback
import warnings
from typing import Any

from ccdexplorer.celery_app import TaskResult, store_result_in_mongo
from ccdexplorer.celery_app import app as celery_app
from ccdexplorer.domain.generic import NET
from ccdexplorer.grpc_client import GRPCClient
from ccdexplorer.mongodb import MongoDB, MongoMotor, net_db
from ccdexplorer.tooter import Tooter
from celery import shared_task
from celery.exceptions import CPendingDeprecationWarning

from ccdexplorer.concordium_client import ConcordiumClient
from ccdexplorer.env import RUN_ON_NET, RUN_LOCAL_STR
from .subscriber import Subscriber
import grpc

warnings.simplefilter("ignore", CPendingDeprecationWarning)

grpcclient = GRPCClient()
tooter = Tooter()
motormongo = MongoMotor(tooter, nearest=True, caller_name="ms_modules")
mongodb = MongoDB(tooter, caller_name="ms_modules")
concordium_client = ConcordiumClient(tooter=tooter)
subscriber = Subscriber(grpcclient, tooter, motormongo, mongodb, concordium_client)

#################################################
processor_for_consumer = "module_deployed"
#################################################


@shared_task(
    name="process_block",
    bind=True,
    track_started=True,
    autoretry_for=(grpc.RpcError, ConnectionError, TimeoutError),
    retry_backoff=True,
    retry_jitter=True,
    max_retries=5,
    ignore_result=True,
)
def process_block(self, processor: str, payload: dict[str, Any]) -> dict | None:
    self.ignore_result = True
    if processor != processor_for_consumer:
        self.ignore_result = True
        return None

    print(f"Handling payload: {payload}")
    block_height = payload.get("height")
    try:
        db_to_use = net_db(mongodb, RUN_ON_NET)
        block_height = payload.get("height")
        assert isinstance(block_height, int)
        net = NET(RUN_ON_NET)
        asyncio.run(subscriber.process_block_for_module(db_to_use, block_height, net))

        # success
        task_doc = TaskResult(
            _id=self.request.id,
            queue=processor,
            block_height=block_height,  # type: ignore
            net=RUN_ON_NET,  # type: ignore
            status="SUCCESS",
            error=None,
            traceback=None,
        )
        store_result_in_mongo(mongodb, task_doc)
        return None

    except grpc.RpcError as e:
        if isinstance(e, grpc.Call) and e.code() == grpc.StatusCode.NOT_FOUND:
            raise ConnectionError("block not found (transient)") from None
        tb = traceback.format_exc()
        print(f"{processor_for_consumer} task failed at height {block_height}: {e}")
        task_doc = TaskResult(
            _id=self.request.id,
            queue=processor,
            block_height=block_height,  # type: ignore
            net=RUN_ON_NET,  # type: ignore
            status="FAILURE",
            error=str(e),
            traceback=tb,
        )
        store_result_in_mongo(mongodb, task_doc)
        raise
    except Exception as e:
        tb = traceback.format_exc()
        print(f"{processor_for_consumer} task failed at height {block_height}: {e}")
        task_doc = TaskResult(
            _id=self.request.id,
            queue=processor,
            block_height=block_height,  # type: ignore
            net=RUN_ON_NET,  # type: ignore
            status="FAILURE",
            error=str(e),
            traceback=tb,
        )
        store_result_in_mongo(mongodb, task_doc)
        # Re-raise so Celery marks FAILURE (and triggers autoretry if configured)
        raise


@shared_task(name="verify_module", ignore_result=True)
def verify_module(module_ref: str) -> None:
    """Verify one module again, as asked for from its page through the api.

    No autoretry: each attempt is a docker build, and the api already limits
    a module to one attempt an hour.
    """
    print(f"Verifying module again on request: {module_ref}")
    asyncio.run(subscriber.verify_module(NET(RUN_ON_NET), concordium_client, module_ref))


def _start_worker() -> None:
    argv = [
        "worker",
        "-Q",
        f"{RUN_ON_NET}:queue:{processor_for_consumer}",
        "-n",
        f"{RUN_ON_NET}:{RUN_LOCAL_STR}:{processor_for_consumer}",
    ]

    celery_app.worker_main(argv)
