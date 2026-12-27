"""No test can write to a real Mongo.

The live tests read from TEST_MONGO_URI, which was meant to be a secondary
and on 2026-12-27 turned out to be the writable primary of production's
replica set: the api smoke test called a new POST route and marked a real
mainnet module "queued". The driver's write methods now refuse for the whole
run, before any network I/O, so a test that tries fails instead of writing.
mongomock and MagicMock collections are separate classes and keep working.
"""

import mongomock
import pytest
from pymongo import AsyncMongoClient, InsertOne, MongoClient

from mongo_write_guard import MongoWriteRefused

# Never connects: the guard has to refuse before the driver does any I/O.
SYNC = MongoClient("mongodb://127.0.0.1:1", connect=False).db.coll
ASYNC = AsyncMongoClient("mongodb://127.0.0.1:1", connect=False).db.coll


@pytest.mark.parametrize(
    "call",
    [
        lambda c: c.insert_one({}),
        lambda c: c.insert_many([{}]),
        lambda c: c.update_one({}, {"$set": {"a": 1}}),
        lambda c: c.update_many({}, {"$set": {"a": 1}}),
        lambda c: c.replace_one({}, {}),
        lambda c: c.delete_one({}),
        lambda c: c.delete_many({}),
        lambda c: c.bulk_write([InsertOne({})]),
        lambda c: c.find_one_and_update({}, {"$set": {"a": 1}}),
        lambda c: c.find_one_and_replace({}, {}),
        lambda c: c.find_one_and_delete({}),
        lambda c: c.create_index("a"),
        lambda c: c.drop(),
        lambda c: c.aggregate([{"$out": "elsewhere"}]),
        lambda c: c.aggregate([{"$match": {}}, {"$merge": "elsewhere"}]),
    ],
)
def test_every_sync_write_is_refused(call):
    with pytest.raises(MongoWriteRefused):
        call(SYNC)


@pytest.mark.asyncio
async def test_async_writes_are_refused():
    with pytest.raises(MongoWriteRefused):
        await ASYNC.find_one_and_update({}, {"$set": {"a": 1}})
    with pytest.raises(MongoWriteRefused):
        await ASYNC.bulk_write([InsertOne({})])


def test_dropping_a_database_is_refused():
    with pytest.raises(MongoWriteRefused):
        MongoClient("mongodb://127.0.0.1:1", connect=False).drop_database("db")


def test_mongomock_still_writes():
    collection = mongomock.MongoClient().db.coll
    collection.insert_one({"_id": 1})
    assert collection.find_one({"_id": 1}) == {"_id": 1}
