"""Make the Mongo driver refuse every write for the whole test run.

The tests that touch Mongo read live data through TEST_MONGO_URI, and that
host has been production's writable primary (2026-12-27, when the api smoke
test marked a real module "queued"). A read-only role on that user is the
real wall; this is the one in the repo, and it fails before any network I/O.

Patched on the driver's classes, so it reaches every client the code builds
(MongoDB, MongoMotor, and any bare MongoClient). mongomock and MagicMock
collections are other classes and are not touched.
"""

from functools import wraps

from pymongo import MongoClient, AsyncMongoClient
from pymongo.asynchronous.collection import AsyncCollection
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.collection import Collection
from pymongo.database import Database


class MongoWriteRefused(RuntimeError):
    """A test tried to write to a real Mongo."""


COLLECTION_WRITES = (
    "insert_one",
    "insert_many",
    "update_one",
    "update_many",
    "replace_one",
    "delete_one",
    "delete_many",
    "bulk_write",
    "find_one_and_update",
    "find_one_and_replace",
    "find_one_and_delete",
    "create_index",
    "create_indexes",
    "create_search_index",
    "create_search_indexes",
    "drop_index",
    "drop_indexes",
    "drop_search_index",
    "update_search_index",
    "drop",
    "rename",
)
DATABASE_WRITES = ("create_collection", "drop_collection")
CLIENT_WRITES = ("drop_database",)
WRITING_STAGES = ("$out", "$merge")


def _refuse(cls, name):
    original = getattr(cls, name, None)
    if original is None:
        return

    @wraps(original)
    def refused(self, *args, **kwargs):
        raise MongoWriteRefused(
            f"{cls.__name__}.{name} in a test: tests must never write to Mongo. "
            "Use mongomock or a mock collection."
        )

    setattr(cls, name, refused)


def _guard_aggregate(cls):
    original = cls.aggregate

    @wraps(original)
    def aggregate(self, pipeline, *args, **kwargs):
        for stage in pipeline or []:
            if isinstance(stage, dict) and any(key in stage for key in WRITING_STAGES):
                raise MongoWriteRefused(
                    f"{cls.__name__}.aggregate with $out/$merge in a test: "
                    "tests must never write to Mongo."
                )
        return original(self, pipeline, *args, **kwargs)

    cls.aggregate = aggregate


def install() -> None:
    for cls in (Collection, AsyncCollection):
        for name in COLLECTION_WRITES:
            _refuse(cls, name)
        _guard_aggregate(cls)
    for cls in (Database, AsyncDatabase):
        for name in DATABASE_WRITES:
            _refuse(cls, name)
    for cls in (MongoClient, AsyncMongoClient):
        for name in CLIENT_WRITES:
            _refuse(cls, name)
