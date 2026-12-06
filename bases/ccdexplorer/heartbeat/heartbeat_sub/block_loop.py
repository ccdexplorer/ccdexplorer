from ccdexplorer.mongodb.core import build_collection_identifier
from .utils import Queue
from .block_processing import BlockProcessing as _block_processing
from ccdexplorer.tooter import TooterChannel, TooterType, Tooter
from ccdexplorer.mongodb import Collections
from ccdexplorer.grpc_client import GRPCClient
from ccdexplorer.grpc_client.CCD_Types import CCD_BlockInfo
from pymongo import ReplaceOne
from pymongo.collection import Collection
from ccdexplorer.domain.generic import NET

from ccdexplorer.env import (
    HEARTBEAT_SPECIAL_PURPOSE,
    MAX_BLOCKS_PER_RUN,
    HEARTBEAT_FETCH_CONCURRENCY,
    DEBUG,
    ADMIN_CHAT_ID,
    HEARTBEAT_PROGRESS_DOCUMENT_ID,
)
import asyncio
import datetime as dt
import grpc

from copy import copy


from rich.console import Console

console = Console()

#: A block that raises holds everything back: it is retried, ahead of the
#: blocks after it, until it goes through, and the pointer never passes it.
#: This is how long between tries -- each one fetches the batch's special
#: events again, and a catching-up batch is up to MAX_BLOCKS_PER_RUN blocks.
BLOCK_RETRY_INTERVAL_SECONDS = 5


class BlockLoop(_block_processing):
    def process_list_of_blocks(self, block_list: list, special_purpose: bool = False):
        self.db: dict[Collections, Collection]

        start = dt.datetime.now()

        # Special events (needed for payday detection) used to be fetched one
        # RPC at a time inside the loop below -- N blocks meant N serial round
        # trips. Blocks in this batch are independent, so fan the fetches out
        # over the shared thread pool instead. Exceptions are captured rather
        # than raised so one block's failure doesn't abort the whole batch's
        # prefetch; they're re-raised per-block below to keep the existing
        # per-block error isolation via log_error_in_mongo.
        net_enum = NET(self.net)

        def _fetch_special_events(block: CCD_BlockInfo):
            try:
                return self.grpc_client.get_block_special_events(block.hash, net_enum)
            except Exception as e:
                return e

        special_events_by_hash = dict(
            zip(
                (b.hash for b in block_list),
                self._grpc_executor.map(_fetch_special_events, block_list),
            )
        )

        last_processed: CCD_BlockInfo | None = None
        while len(block_list) > 0:
            current_block_to_process: CCD_BlockInfo = block_list.pop(0)
            height = current_block_to_process.height
            marks = {q: len(queued) for q, queued in self.queues.items()}

            try:
                self.add_block_and_txs_to_queue(current_block_to_process)

                special_events = special_events_by_hash[current_block_to_process.hash]
                if isinstance(special_events, Exception):
                    raise special_events
                self.lookout_for_payday(current_block_to_process, special_events)
                self.lookout_for_end_of_day(current_block_to_process)

                self.special_purpose_remove_from_helper(special_purpose, current_block_to_process)

            except Exception as e:
                if special_purpose:
                    # Stays in the special-purpose list, so it is tried again.
                    self.log_error_in_mongo(e, current_block_to_process)  # type: ignore
                    continue
                # Undo what it queued and try it again next cycle, ahead of
                # the blocks after it: nothing gets past a block that fails.
                for q, mark in marks.items():
                    del self.queues[q][mark:]
                block_list.insert(0, current_block_to_process)
                self.retry_not_before = dt.datetime.now(dt.UTC) + dt.timedelta(
                    seconds=BLOCK_RETRY_INTERVAL_SECONDS
                )
                console.log(f"Block {height:,.0f} failed, retrying: {type(e).__name__}: {e}")
                if height not in self._first_failure:
                    self._first_failure[height] = dt.datetime.now(dt.UTC)
                    # Recorded already if this process was restarted while
                    # stuck (the watchdog does that after two minutes), and
                    # then the admin chat has heard about it.
                    already_stuck = (
                        self.db[Collections.helpers].find_one({"_id": f"block_failure_{height}"})
                        is not None
                    )
                    self.log_error_in_mongo(e, current_block_to_process)  # type: ignore
                    if not already_stuck:
                        self.tooter.relay(
                            channel=TooterChannel.NOTIFIER,
                            title="",
                            chat_id=int(ADMIN_CHAT_ID),  # type: ignore
                            body=(
                                f"Heartbeat on {self.net} is stuck on block {height:,.0f} and "
                                f"retries it every {BLOCK_RETRY_INTERVAL_SECONDS}s: "
                                f"{type(e).__name__}: {e}"
                            ),
                            notifier_type=TooterType.REQUESTS_ERROR,
                        )
                break
            if self._first_failure.pop(height, None) is not None:
                # Recorded only while it is stuck.
                self.db[Collections.helpers].delete_one({"_id": f"block_failure_{height}"})
                self.tooter.relay(
                    channel=TooterChannel.NOTIFIER,
                    title="",
                    chat_id=int(ADMIN_CHAT_ID),  # type: ignore
                    body=f"Heartbeat on {self.net} got past block {height:,.0f}.",
                    notifier_type=TooterType.REQUESTS_ERROR,
                )
            last_processed = current_block_to_process
        duration = dt.datetime.now() - start
        console.log(
            f"Spent {duration.total_seconds():,.0f} sec on {len(self.queues[Queue.transactions]):,.0f} txs."
        )

        return last_processed

    def special_purpose_remove_from_helper(self, special_purpose, current_block_to_process):
        if special_purpose:
            # if it's a special purpose block, we need to remove it from the helper
            result: dict = self.db[Collections.helpers].find_one({"_id": HEARTBEAT_SPECIAL_PURPOSE})  # type: ignore
            if result is not None:
                result: dict
                heights: list = result["heights"]
                try:
                    heights.remove(current_block_to_process.height)
                except ValueError:
                    pass
                result.update({"heights": heights})
            _ = self.db[Collections.helpers].bulk_write(
                [
                    ReplaceOne(
                        {"_id": HEARTBEAT_SPECIAL_PURPOSE},
                        replacement=result,
                        upsert=True,
                        namespace=build_collection_identifier(self.namespace, Collections.helpers),
                    )
                ]
            )

    async def process_blocks(self):
        """
        This method takes the queue `finalized_block_infos_to_process` and processes
        each block.
        """
        self.finalized_block_infos_to_process: list[CCD_BlockInfo]
        # while True:
        if self.retry_not_before and dt.datetime.now(dt.UTC) < self.retry_not_before:
            return
        if len(self.finalized_block_infos_to_process) > 0:
            pp = copy(self.finalized_block_infos_to_process)
            # this is the last block that was processed
            current_block_to_process = self.process_list_of_blocks(
                self.finalized_block_infos_to_process
            )
            if current_block_to_process is None:
                return
            # Queued, not stored: send_to_mongo moves the pointer once the
            # flush that carries this block has succeeded.
            self.queued_up_to_height = current_block_to_process.height
            if len(pp) == 1:
                console.log(f"Block processed: {pp[0].height:,.0f}")
            else:
                console.log(f"Blocks processed: {pp[0].height:,.0f} - {pp[-1].height:,.0f}")
            # await asyncio.sleep(1)

    async def process_special_purpose_blocks(self):
        """
        This method takes the queue `special_purpose_block_infos_to_process` and processes
        each block.
        """
        self.special_purpose_block_infos_to_process: list[CCD_BlockInfo]
        # while True:
        if len(self.special_purpose_block_infos_to_process) > 0:
            pp = copy(self.special_purpose_block_infos_to_process)
            # this is the last block that was processed

            _ = self.process_list_of_blocks(
                self.special_purpose_block_infos_to_process, special_purpose=True
            )

            if len(pp) == 1:
                console.log(f"SP Block processed: {pp[0].height:,.0f}")
            else:
                console.log(f"SP Blocks processed: {pp[0].height:,.0f} - {pp[-1].height:,.0f}")
            # await asyncio.sleep(5)

    async def get_special_purpose_blocks(self):
        """
        This methods gets special purpose blocks from the chosen net.
        It batches blocks up to MAX_BLOCKS_PER_RUN and stores blocks to be
        processed in the queue `finalized_block_infos_to_process`.
        """
        # while True:
        result = self.db[Collections.helpers].find_one({"_id": HEARTBEAT_SPECIAL_PURPOSE})
        if result:
            for height in result["heights"]:
                try:
                    self.special_purpose_block_infos_to_process.append(
                        self.grpc_client.get_finalized_block_at_height(int(height), NET(self.net))
                    )

                except grpc.RpcError as rpc_error:
                    self.tooter.relay(
                        channel=TooterChannel.NOTIFIER,
                        title="",
                        chat_id=int(ADMIN_CHAT_ID),  # type: ignore
                        body=f"Heartbeat on {self.net} received GRPC Error {rpc_error}. Exiting to restart.",
                        notifier_type=TooterType.REQUESTS_ERROR,
                    )
                    exit()

            # await asyncio.sleep(10)

    async def get_finalized_blocks(self):
        """
        This methods gets finalized blocks from the chosen net.
        It batches blocks up to MAX_BLOCKS_PER_RUN and stores blocks to be
        processed in the queue `finalized_block_infos_to_process`.
        """
        self.tooter: Tooter
        self.grpc_client: GRPCClient
        self.net: str
        self.internal_freqency_timer: dt.datetime
        if DEBUG:
            console.log("get_finalized_blocks")
        # while True:
        # this comparison makes sure that if we haven't logged a new block in 2 min
        # something somewhere has gone wrong. Hoping that a restart will fix things...
        current_time = dt.datetime.now().astimezone(tz=dt.timezone.utc)
        if (current_time - self.internal_freqency_timer).total_seconds() > 2 * 60:
            self.tooter.relay(
                channel=TooterChannel.NOTIFIER,
                title="",
                chat_id=int(ADMIN_CHAT_ID),  # type: ignore
                body=f"Heartbeat on {self.net} seems to not have processed a new block in 2 min? Exiting to restart.",
                notifier_type=TooterType.REQUESTS_ERROR,
            )
            exit()

        result = self.db[Collections.helpers].find_one({"_id": HEARTBEAT_PROGRESS_DOCUMENT_ID})
        # Blocks already processed but still waiting for the flush are past
        # the stored pointer; they must not be fetched and queued twice.
        heartbeat_last_processed_block_height = max(
            result["height"],  # type: ignore
            self.queued_up_to_height or 0,
        )
        if DEBUG:
            console.log(f"{heartbeat_last_processed_block_height=}")

        # Build the contiguous run of heights we still need to request: start
        # right after the last processed height and stop the moment we reach
        # a height that's already sitting in the queue (matches the previous
        # one-at-a-time loop's stop condition).
        already_queued_heights = {x.height for x in self.finalized_block_infos_to_process}
        heights_to_request: list[int] = []
        height = heartbeat_last_processed_block_height
        while len(heights_to_request) < MAX_BLOCKS_PER_RUN:
            height += 1
            if height in already_queued_heights:
                if DEBUG:
                    console.log(f"Block already in queue: {height}")
                break
            heights_to_request.append(height)

        # Fetch in small concurrent batches instead of one blocking RPC per
        # height: each get_finalized_block_at_height() call is a network
        # round trip, and heights are independent until we hit one that
        # isn't finalized yet. Batching bounds how many "wasted" calls we
        # make past the chain tip to a single batch width.
        net_enum = NET(self.net)
        loop = asyncio.get_running_loop()

        newly_fetched: list[CCD_BlockInfo] = []
        for batch_start in range(0, len(heights_to_request), HEARTBEAT_FETCH_CONCURRENCY):
            batch = heights_to_request[batch_start : batch_start + HEARTBEAT_FETCH_CONCURRENCY]
            try:
                results = await asyncio.gather(
                    *(
                        loop.run_in_executor(
                            self._grpc_executor,
                            self.grpc_client.get_finalized_block_at_height,
                            h,
                            net_enum,
                        )
                        for h in batch
                    )
                )
            except (grpc._channel._InactiveRpcError, ValueError) as rpc_error:
                self.tooter.relay(
                    channel=TooterChannel.NOTIFIER,
                    title="",
                    chat_id=int(ADMIN_CHAT_ID),  # type: ignore
                    body=f"Heartbeat on {self.net} received GRPC Error {rpc_error}. Exiting to restart.",
                    notifier_type=TooterType.REQUESTS_ERROR,
                )
                exit()

            reached_unfinalized_block = False
            for finalized_block_info_at_height in results:
                if finalized_block_info_at_height:
                    self.finalized_block_infos_to_process.append(finalized_block_info_at_height)
                    newly_fetched.append(finalized_block_info_at_height)
                else:
                    reached_unfinalized_block = True
                    break
            if reached_unfinalized_block:
                break
        if DEBUG:
            console.log(f"{len(self.finalized_block_infos_to_process)=}")
        # Only log/announce when this call actually fetched something new --
        # otherwise a block already sitting in the queue (fetched by an
        # earlier call, not yet drained by process_blocks) gets re-announced
        # every time this runs, which can be many times per second.
        if newly_fetched:
            if len(newly_fetched) == 1:
                console.log(f"Block retrieved: {newly_fetched[0].height:,.0f}")
            else:
                console.log(
                    f"Blocks retrieved: {newly_fetched[0].height:,.0f} - {newly_fetched[-1].height:,.0f}"
                )
                if (
                    self.finalized_block_infos_to_process[0].height
                    > self.finalized_block_infos_to_process[-1].height
                ):
                    self.tooter.relay(
                        channel=TooterChannel.NOTIFIER,
                        title="",
                        chat_id=int(ADMIN_CHAT_ID),  # type: ignore
                        body=f"Heartbeat on {self.net} seems to be in a loop? Exiting to restart.",
                        notifier_type=TooterType.REQUESTS_ERROR,
                    )
                    exit()
