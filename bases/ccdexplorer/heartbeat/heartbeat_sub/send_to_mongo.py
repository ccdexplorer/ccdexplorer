import datetime as dt

from .utils import Utils, Queue
from ccdexplorer.mongodb import Collections, MongoDB
from ccdexplorer.tooter import TooterChannel, TooterType, Tooter
from pymongo.collection import Collection
from pymongo.results import ClientBulkWriteResult
from pymongo.asynchronous.collection import AsyncCollection


from ccdexplorer.env import ADMIN_CHAT_ID

from rich.console import Console

console = Console()


class SendToMongo(Utils):
    async def send_to_mongo(self):
        """
        This method takes all queues with mongoDB messages and sends them to the
        respective collections.
        """
        self.queues: dict[Queue, list]
        self.db: dict[Collections, Collection]
        self.motordb: dict[Collections, AsyncCollection]
        self.mongodb: MongoDB
        self.tooter: Tooter
        self.net: str

        # Taken off the queues for this flush, and put back if it fails: they
        # are idempotent upserts, so the next cycle simply tries them again.
        taken: dict[Queue, list] = {}
        for q in (Queue.special_events, Queue.transactions, Queue.blocks):  # blocks LAST
            taken[q] = self.queues.get(q) or []
            self.queues[q] = []
        ops: list = [op for q in taken for op in taken[q]]
        # Everything up to this height of the main run is in these ops (or
        # in an earlier flush), and nothing queues between here and the write.
        up_to = self.queued_up_to_height

        if ops:
            try:
                result: ClientBulkWriteResult = self.mongodb.connection.bulk_write(ops)
            except Exception as e:
                for q, kept in taken.items():
                    self.queues[q] = kept + self.queues[q]
                self.alert_flush_failure(e)
                return

            if len(self.queues[Queue.block_heights]) == 1:
                console.log(f"Sent to Mongo  : {self.queues[Queue.block_heights][0]:,.0f}")
            elif self.queues[Queue.block_heights]:
                console.log(
                    f"Sent to Mongo   : {self.queues[Queue.block_heights][0]:,.0f} - {self.queues[Queue.block_heights][-1]:,.0f}"
                )
            if result.upserted_count > 0:
                console.log(f"Upserted: {result.upserted_count:,.0f}")
            if result.matched_count > 0:
                console.log(f"Matched:  {result.matched_count:,.0f}")
            if result.modified_count > 0:
                console.log(f"Modified: {result.modified_count:,.0f}")
            self.queues[Queue.block_heights] = []

        if self.queues[Queue.block_per_day]:
            per_day = self.queues[Queue.block_per_day]
            self.queues[Queue.block_per_day] = []
            try:
                result2 = self.db[Collections.blocks_per_day].bulk_write(per_day)
            except Exception as e:
                self.queues[Queue.block_per_day] = per_day + self.queues[Queue.block_per_day]
                self.alert_flush_failure(e)
                return
            console.log(f"End of day: U {result2.upserted_count:5,.0f}")

        self.last_flush_alert = None
        if up_to is not None and (self.pointer_written is None or up_to > self.pointer_written):
            self.log_last_processed_message_in_mongo(up_to)
            self.pointer_written = up_to

    def alert_flush_failure(self, e: Exception) -> None:
        """Every failure to the console; to the admin chat at most once a
        minute, since a failing flush is retried every half second."""
        console.log(e)
        now = dt.datetime.now(dt.UTC)
        if self.last_flush_alert and (now - self.last_flush_alert).total_seconds() < 60:
            return
        self.last_flush_alert = now
        self.tooter.relay(
            channel=TooterChannel.NOTIFIER,
            title="",
            chat_id=int(ADMIN_CHAT_ID),  # type: ignore
            body=f"Heartbeat on {self.net} send_to_mongo: {e}",
            notifier_type=TooterType.MONGODB_ERROR,
        )
