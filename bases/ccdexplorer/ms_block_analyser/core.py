#!/usr/bin/env python3
from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
from contextlib import asynccontextmanager
import traceback
from typing import Any, Dict, Optional
import uuid

from ccdexplorer.celery_app import TaskResult, store_result_in_mongo
from ccdexplorer.celery_app import app as celery_app
from ccdexplorer.domain.generic import NET
from ccdexplorer.env import REDIS_URL, RUN_ON_NET
from ccdexplorer.grpc_client import GRPCClient
from ccdexplorer.ms_block_analyser.node_fallback import fetch_block_events
from ccdexplorer.mongodb import Collections, MongoMotor, net_db
from ccdexplorer.mongodb.core import MongoDB
from ccdexplorer.single_instance import SingleInstanceLock
from ccdexplorer.tooter import Tooter
from pydantic import BaseModel
from pymongo.asynchronous.collection import AsyncCollection
from pymongo.errors import PyMongoError
from redis.asyncio import Redis

grpcclient = GRPCClient()
tooter = Tooter()
motormongo = MongoMotor(tooter, nearest=True, caller_name="ms_block_analyser")
mongodb = MongoDB(tooter, nearest=True, caller_name="ms_block_analyser")


class Settings(BaseModel):
    grpcclient: GRPCClient = grpcclient
    motormongo: MongoMotor = motormongo
    mongodb: MongoDB = mongodb
    redis_url: str | None = REDIS_URL

    resume_token_key: str = os.getenv(
        "RESUME_TOKEN_KEY", f"{RUN_ON_NET}:change_stream:resume_token"
    )
    reconnect_backoff_seconds: float = float(os.getenv("RECONNECT_BACKOFF", "5.0"))

    model_config = {"arbitrary_types_allowed": True}


async def publish_to_celery(processor: str, payload: Dict[str, Any]) -> None:
    """
    Publish one task per processor to queue: {RUN_ON_NET}:queue:{processor}.
    Uses send_task so producer has zero dependency on worker code.
    """
    task_name = "process_block"
    qname = f"{RUN_ON_NET}:queue:{processor}"
    await asyncio.to_thread(
        celery_app.send_task,
        task_name,
        args=[],  # prefer kwargs for clarity
        kwargs={"processor": processor, "payload": payload},
        queue=qname,
    )


def extract_processors(block_hash: str) -> list[str]:
    """
    Return the list of processors that should handle this block.
    """
    # always include
    processors = ["events_and_impacted", "indexers"]

    # Its own node may be behind the one heartbeat stored the block from.
    block = fetch_block_events(grpcclient, block_hash, NET(RUN_ON_NET))
    transactions = block.transaction_summaries

    account_creation = any([tx.account_creation for tx in transactions])
    token_creation = any([tx.token_creation for tx in transactions])

    contract_initialized = any(
        [
            tx.account_transaction.effects.contract_initialized
            for tx in transactions
            if tx.account_transaction
        ]
    )

    token_update_effect = any(
        [
            tx.account_transaction.effects.token_update_effect
            for tx in transactions
            if tx.account_transaction
        ]
    )

    # PLT lock create/destroy events land under meta_update_effect, a
    # separate effect type from token_update_effect -- without this, a block
    # containing only a lock create/destroy tx never gets routed to ms_plt.
    meta_update_effect = any(
        [
            tx.account_transaction.effects.meta_update_effect
            for tx in transactions
            if tx.account_transaction
        ]
    )

    module_deployed = any(
        [
            tx.account_transaction.effects.module_deployed
            for tx in transactions
            if tx.account_transaction
        ]
    )

    contract_upgraded = any(
        [
            effect.upgraded
            for tx in transactions
            if tx.account_transaction and tx.account_transaction.effects.contract_update_issued
            for effect in tx.account_transaction.effects.contract_update_issued.effects
            if effect.upgraded
        ]
    )

    if account_creation:
        processors.append("account_creation")

    if contract_initialized or contract_upgraded:
        processors.append("contract")

    if module_deployed:
        processors.append("module_deployed")

    if token_creation or token_update_effect or meta_update_effect:
        processors.append("plt")

    return processors


def stream_name_for(processor: str) -> str:
    return f"blocks:{processor}:{RUN_ON_NET}"


# ----------------------------
# Redis helpers
# ----------------------------


@asynccontextmanager
async def redis_client(url: str):
    r = Redis.from_url(url, decode_responses=False)
    try:
        yield r
    finally:
        await r.aclose()


async def save_resume_token(r: Redis, token: Dict[str, Any], settings: Settings) -> None:
    await r.set(settings.resume_token_key, json.dumps(token).encode())


async def load_resume_token(r: Redis, settings: Settings) -> Optional[Dict[str, Any]]:
    raw = await r.get(settings.resume_token_key)
    if not raw:
        return None
    try:
        return json.loads(raw.decode())
    except Exception:
        return None


class Shutdown:
    def __init__(self) -> None:
        self._e = asyncio.Event()

    def trigger(self, *_):
        self._e.set()

    @property
    def is_set(self):
        return self._e.is_set()

    async def wait(self):
        await self._e.wait()


async def watch_loop(stop: Shutdown):
    settings = Settings()
    db: dict[Collections, AsyncCollection] = net_db(settings.motormongo, RUN_ON_NET)
    while not stop.is_set:
        try:
            r = Redis.from_url(settings.redis_url, decode_responses=False)  # type: ignore

            resume = await load_resume_token(r, settings)
            kwargs: Dict[str, Any] = {
                "pipeline": [
                    {"$match": {"operationType": {"$in": ["insert", "replace"]}}},
                    {
                        "$project": {
                            "documentKey._id": 1,
                            "fullDocument.height": 1,
                            "fullDocument.transaction_count": 1,
                            "fullDocument.slot_time": 1,
                        }
                    },
                ],
            }
            if resume:
                kwargs["resume_after"] = resume

            # right before async with coll.watch(**kwargs)
            mode = "fresh"
            if "resume_after" in kwargs:
                mode = "resume_after"
            elif "startAtOperationTime" in kwargs:
                mode = "startAtOperationTime"
            print(
                f"[producer] opening change stream mode={mode} on {Collections.blocks.value} on {RUN_ON_NET}",
                file=sys.stderr,
            )

            coll: AsyncCollection = db[Collections.blocks]
            stream = await coll.watch(**kwargs)
            async with stream as change_stream:
                async for change in change_stream:
                    if stop.is_set:
                        break

                    try:
                        if "_id" in change:
                            await save_resume_token(r, change["_id"], settings)

                        block_hash = change.get("documentKey", {}).get("_id")
                        height = change.get("fullDocument", {}).get("height")
                        transaction_count = change.get("fullDocument", {}).get(
                            "transaction_count", 0
                        )
                        payload = {}
                        # we need to always inspect and run indexers, as this looks as special events (oa primed/suspended)
                        # otherwise we are missing payday blocks without transactions.
                        # if transaction_count == 0:
                        #     print(f"{height:,.0f} - skip")
                        #     continue

                        slot_time = change.get("fullDocument", {}).get("slot_time")
                        if not slot_time:
                            print(
                                f"[producer][warning] missing slot_time for block {height}",
                                file=sys.stderr,
                            )
                        payload["height"] = height
                        payload["block_hash"] = block_hash

                        processors = extract_processors(block_hash)

                        print(f"{payload['height']:,.0f} - {processors}")
                        for proc in processors:
                            await publish_to_celery(proc, payload)
                        task_doc = TaskResult(
                            _id=str(uuid.uuid4()),
                            queue="block_analyser",
                            block_height=height,  # type: ignore
                            slot_time=slot_time,
                            net=RUN_ON_NET,  # type: ignore
                            status="SUCCESS",
                            error=None,
                            traceback=None,
                        )
                        store_result_in_mongo(settings.mongodb, task_doc)
                    except Exception as e:
                        tb = traceback.format_exc()
                        print(f"[producer][event-error] {e!r}", file=sys.stderr)
                        task_doc = TaskResult(
                            _id=str(uuid.uuid4()),
                            queue="block_analyser",
                            block_height=height,  # type: ignore
                            net=RUN_ON_NET,  # type: ignore
                            status="FAILURE",
                            error=str(e),
                            traceback=tb,
                        )
                        store_result_in_mongo(settings.mongodb, task_doc)

            await r.aclose()
            await motormongo.connection.close()

        except (PyMongoError, OSError) as e:
            print(
                f"[producer][watch-loop] {e!r}; backoff {settings.reconnect_backoff_seconds}s",
                file=sys.stderr,
            )
            await asyncio.sleep(settings.reconnect_backoff_seconds)
        except asyncio.CancelledError:
            break
        except Exception as e:
            print(f"[producer][unexpected] {e!r}", file=sys.stderr)
            await asyncio.sleep(settings.reconnect_backoff_seconds)


# Only one block analyser per net may run. It tails a change stream and
# publishes one Celery task per processor per block, so a second copy publishes
# every block twice and every worker downstream repeats its work. The two
# copies would also fight over one resume-token key in Redis.
STANDBY_POLL_SECONDS = 15


async def wait_for_our_turn(lock: SingleInstanceLock) -> None:
    """Stand by until the lease is ours, rather than exiting.

    Waiting makes a second deployment a warm standby: it sits here while the
    other copy works and takes over by itself within a lease once that copy
    stops renewing, so a host failover needs nobody to press anything.
    """
    announced = False
    while not lock.acquire():
        if not announced:
            print(
                f"[producer] another block analyser holds the {RUN_ON_NET} lock; "
                f"standing by, checking every {STANDBY_POLL_SECONDS}s",
                file=sys.stderr,
            )
            announced = True
        await asyncio.sleep(STANDBY_POLL_SECONDS)


async def main():
    stop = Shutdown()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            asyncio.get_running_loop().add_signal_handler(sig, stop.trigger, sig, None)
        except NotImplementedError:
            signal.signal(sig, stop.trigger)

    lock = SingleInstanceLock(
        collection=net_db(mongodb, RUN_ON_NET)[Collections.helpers],
        service=f"ms_block_analyser:{RUN_ON_NET}",
    )
    await wait_for_our_turn(lock)
    print(f"[producer] holding the lock for {RUN_ON_NET} as {lock.holder}", file=sys.stderr)

    loop = asyncio.get_running_loop()

    def lease_lost() -> None:
        # The renewer is a plain thread, and asyncio.Event.set is not
        # thread-safe, so the shutdown has to be handed back to the loop.
        print(
            f"[producer] lost the {RUN_ON_NET} single-instance lease; shutting down",
            file=sys.stderr,
        )
        loop.call_soon_threadsafe(stop.trigger)

    lock.start_renewing(on_lost=lease_lost)
    try:
        await watch_loop(stop)
    finally:
        lock.stop_renewing()
        lock.release()


if __name__ == "__main__":
    asyncio.run(main())
