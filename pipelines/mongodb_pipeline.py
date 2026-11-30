"""Native MongoDB parsing and Q1-Q3 over all batches of one isolated run (Member 2).

Per batch (timed): insert the untouched raw lines into a run-specific staging
collection, parse them with an aggregation pipeline (pipelines/mongodb_parser.py),
$merge the outcomes into the run's parsed collection, then count valid and
malformed documents per reason inside MongoDB. finalize() runs Q1-Q3 as
aggregation pipelines over every batch. teardown() (after the timer) drops the
run's own collections; set MONGO_KEEP_RUN_DATA=1 to keep them for inspection.
"""
import os
import sys

from pymongo import ASCENDING, MongoClient
from pymongo.errors import PyMongoError

from pipelines.base import BaseETLPipeline
from pipelines.contracts import RESULT_COLUMNS

from pipelines.mongodb_parser import build_parse_stages


def q1_pipeline(run_id):
    return [
        {"$match": {"run_id": run_id, "valid": True}},
        {"$group": {"_id": {"log_date": "$log_date", "status_code": "$status_code"},
                    "request_count": {"$sum": 1},
                    "total_bytes": {"$sum": "$bytes_transferred"}}},
        {"$project": {"_id": 0, "log_date": "$_id.log_date", "status_code": "$_id.status_code",
                      "request_count": 1, "total_bytes": 1}},
        {"$sort": {"log_date": 1, "status_code": 1}},
    ]


def q2_pipeline(run_id, top_n=20):
    return [
        {"$match": {"run_id": run_id, "valid": True}},
        {"$group": {"_id": {"r": "$resource_path", "h": "$host"},
                    "n": {"$sum": 1}, "b": {"$sum": "$bytes_transferred"}}},
        {"$group": {"_id": "$_id.r",
                    "request_count": {"$sum": "$n"},
                    "total_bytes": {"$sum": "$b"},
                    "distinct_host_count": {"$sum": 1}}},      # one doc per distinct host
        {"$sort": {"request_count": -1, "_id": 1}},           # deterministic tie-break
        {"$limit": top_n},
        {"$project": {"_id": 0, "resource_path": "$_id", "request_count": 1,
                      "total_bytes": 1, "distinct_host_count": 1}},
    ]


def q3_pipeline(run_id):
    is_error = {"$and": [{"$gte": ["$status_code", 400]}, {"$lte": ["$status_code", 599]}]}
    return [
        {"$match": {"run_id": run_id, "valid": True}},
        {"$group": {"_id": {"d": "$log_date", "h": "$log_hour", "host": "$host"},
                    "total": {"$sum": 1},
                    "errors": {"$sum": {"$cond": [is_error, 1, 0]}}}},
        {"$group": {"_id": {"d": "$_id.d", "h": "$_id.h"},
                    "total_request_count": {"$sum": "$total"},
                    "error_request_count": {"$sum": "$errors"},
                    "distinct_error_hosts": {"$sum": {"$cond": [{"$gt": ["$errors", 0]}, 1, 0]}}}},
        {"$project": {"_id": 0, "log_date": "$_id.d", "log_hour": "$_id.h",
                      "error_request_count": 1, "total_request_count": 1,
                      "error_rate": {"$divide": ["$error_request_count", "$total_request_count"]},
                      "distinct_error_hosts": 1}},
        {"$sort": {"log_date": 1, "log_hour": 1}},
    ]


# Column order required by the spec (used to build ordered row dicts)
Q1_COLS = list(RESULT_COLUMNS["q1"])
Q2_COLS = list(RESULT_COLUMNS["q2"])
Q3_COLS = list(RESULT_COLUMNS["q3"])


def batch_accounting_pipeline(batch_id):
    """Native per-batch accounting: documents per malformed reason (None = valid)."""
    return [
        {"$match": {"batch_id": batch_id}},
        {"$group": {"_id": "$reason", "n": {"$sum": 1}}},
    ]


def _rows(cursor, cols):
    return [{c: doc[c] for c in cols} for doc in cursor]


def _keep_run_data():
    return os.environ.get("MONGO_KEEP_RUN_DATA", "").strip().lower() in ("1", "true", "yes")


class MongoDBPipeline(BaseETLPipeline):
    name = "mongodb"

    STAGING = "nasa_logs_staging"
    PARSED = "nasa_logs_parsed"

    def __init__(self, uri=None, db_name=None):
        self.uri = uri or os.environ.get("MONGO_URI", "mongodb://localhost:27017")
        self.db_name = db_name or os.environ.get("MONGO_DB", "nasa_etl")
        self.client = None
        self.db = None
        self.batch_metadata = {}

    # -- setup: NOT timed ------------------------------------------------------
    def setup(self, run_id):
        super().setup(run_id)
        self.batch_metadata = {}
        self.client = MongoClient(self.uri, serverSelectionTimeoutMS=5000)
        self.client.admin.command("ping")             # fail fast if mongod is down
        self.db = self.client[self.db_name]
        self.STAGING = "nasa_staging_" + run_id
        self.PARSED = "nasa_parsed_" + run_id
        existing = set(self.db.list_collection_names()) & {self.STAGING, self.PARSED}
        if existing:
            self.client.close()
            self.client = self.db = None
            raise RuntimeError(f"MongoDB collections for run {run_id} already exist: {sorted(existing)}")
        status = self.client.admin.command("serverStatus")
        self.engine_versions = {"mongodb": status["version"],
                                "mode": f"standalone mongod ({status['storageEngine']['name']})"}
        # serves the per-batch accounting in process_batch()
        self.db[self.PARSED].create_index([("batch_id", ASCENDING), ("valid", ASCENDING)])

    # -- per batch: timed --------------------------------------------------------
    def process_batch(self, batch_id, raw_lines):
        self.check_batch(batch_id, raw_lines)
        staging = self.db[self.STAGING]
        # E: raw lines only, untouched (no Python parsing)
        staging.insert_many(
            [{"run_id": self.run_id, "batch_id": batch_id, "line_no": i, "raw": line}
             for i, line in enumerate(raw_lines)],
            ordered=False)
        # T: parse inside MongoDB, write to the parsed collection.
        # whenMatched "fail": staging _ids are fresh ObjectIds so they never
        # collide; this skips the replace path and is ~2x faster than "replace".
        list(staging.aggregate(
            build_parse_stages(self.run_id, batch_id) + [
                {"$merge": {"into": self.PARSED, "whenMatched": "fail",
                            "whenNotMatched": "insert"}}],
            allowDiskUse=True, collation={"locale": "simple"}))
        # staging holds exactly one batch: dropping it is O(1), delete_many is not
        staging.drop()
        counts = {doc["_id"]: doc["n"] for doc in self.db[self.PARSED].aggregate(
            batch_accounting_pipeline(batch_id))}
        valid = counts.pop(None, 0)
        bad = sum(counts.values())
        if valid + bad != len(raw_lines):
            raise RuntimeError(f"MongoDB parsed {valid + bad} documents for batch {batch_id} "
                               f"but the batch has {len(raw_lines)} raw lines")
        self.batch_metadata[batch_id] = {"input": len(raw_lines), "valid": valid, "malformed": bad,
                                         "malformed_reasons": dict(sorted(counts.items()))}
        self._next_batch_id += 1
        return bad

    # -- after last batch: timed -----------------------------------------------
    def finalize(self):
        if self._finalized:
            raise ValueError("This run has already been finalized")
        if self._next_batch_id == 1:
            raise ValueError("No input records to process")
        parsed = self.db[self.PARSED]
        results = {
            "q1": _rows(parsed.aggregate(q1_pipeline(self.run_id), allowDiskUse=True, collation={"locale": "simple"}), Q1_COLS),
            "q2": _rows(parsed.aggregate(q2_pipeline(self.run_id), allowDiskUse=True, collation={"locale": "simple"}), Q2_COLS),
            "q3": _rows(parsed.aggregate(q3_pipeline(self.run_id), allowDiskUse=True, collation={"locale": "simple"}), Q3_COLS),
        }
        self._finalized = True
        return results

    def teardown(self):
        """After the timer: drop only this run's collections, then disconnect."""
        if self.client is None:
            return
        try:
            if self.db is not None and not _keep_run_data():
                self.db.drop_collection(self.STAGING)
                self.db.drop_collection(self.PARSED)
        except PyMongoError as error:  # never mask the run's own outcome or error
            print(f"[warning] could not drop MongoDB collections of run {self.run_id}: {error}",
                  file=sys.stderr, flush=True)
        finally:
            self.client.close()
            self.client = self.db = None
