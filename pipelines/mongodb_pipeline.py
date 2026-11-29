"""Native MongoDB parsing and Q1-Q3 over all batches of one isolated run."""
import os

from pymongo import ASCENDING, MongoClient

from pipelines.base import BaseETLPipeline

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
Q1_COLS = ["log_date", "status_code", "request_count", "total_bytes"]
Q2_COLS = ["resource_path", "request_count", "total_bytes", "distinct_host_count"]
Q3_COLS = ["log_date", "log_hour", "error_request_count", "total_request_count",
           "error_rate", "distinct_error_hosts"]


def _rows(cursor, cols):
    return [{c: doc[c] for c in cols} for doc in cursor]


class MongoDBPipeline(BaseETLPipeline):
    name = "mongodb"

    STAGING = "nasa_logs_staging"
    PARSED = "nasa_logs_parsed"

    def __init__(self, uri=None, db_name=None):
        self.uri = uri or os.environ.get("MONGO_URI", "mongodb://localhost:27017")
        self.db_name = db_name or os.environ.get("MONGO_DB", "nasa_etl")
        self.client = None
        self.db = None
        self.batch_malformed = {}

    # -- setup: NOT timed ------------------------------------------------------
    def setup(self, run_id):
        super().setup(run_id)
        self.client = MongoClient(self.uri, serverSelectionTimeoutMS=5000)
        self.client.admin.command("ping")             # fail fast if mongod is down
        self.db = self.client[self.db_name]
        self.STAGING = "nasa_staging_" + run_id
        self.PARSED = "nasa_parsed_" + run_id
        self.engine_versions = {"mongodb": self.client.server_info()["version"]}
        # serves the per-batch malformed count in process_batch()
        self.db[self.PARSED].create_index([("batch_id", ASCENDING), ("valid", ASCENDING)])

    # -- per batch: timed --------------------------------------------------------
    def process_batch(self, batch_id, raw_lines):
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
        bad = self.db[self.PARSED].count_documents(
            {"run_id": self.run_id, "valid": False, "batch_id": batch_id})
        self.batch_malformed[batch_id] = bad
        return bad

    # -- after last batch: timed -----------------------------------------------
    def finalize(self):
        parsed = self.db[self.PARSED]
        return {
            "q1": _rows(parsed.aggregate(q1_pipeline(self.run_id), allowDiskUse=True, collation={"locale": "simple"}), Q1_COLS),
            "q2": _rows(parsed.aggregate(q2_pipeline(self.run_id), allowDiskUse=True, collation={"locale": "simple"}), Q2_COLS),
            "q3": _rows(parsed.aggregate(q3_pipeline(self.run_id), allowDiskUse=True, collation={"locale": "simple"}), Q3_COLS),
        }

    def teardown(self):
        if self.client is not None:
            self.client.close()
            self.client = None
