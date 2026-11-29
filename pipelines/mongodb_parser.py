"""The nasa-log-v2 contract expressed entirely as MongoDB aggregation stages."""
MONTHS = ["jan", "feb", "mar", "apr", "may", "jun",
          "jul", "aug", "sep", "oct", "nov", "dec"]
LINE = (r'\A([^ \t]+)[ \t]+[^ \t]+[ \t]+[^ \t]+[ \t]+'
        r'\[([^\]]+)\][ \t]+"(.*)"[ \t]+([0-9]{3})'
        r'(?:[ \t]+([^ \t]+))?[ \t]*\z')
TIME = (r'\A([0-9]{2})/([A-Za-z]{3})/([0-9]{4}):'
        r'([0-9]{2}):([0-9]{2}):([0-9]{2}) ([+-])([0-9]{2})([0-9]{2})\z')
REQUEST = r'\A([A-Za-z]+)[ \t]+(.+?)(?:[ \t]+(HTTP/[0-9]+\.[0-9]+))?\z'


def capture(field, index):
    return {"$ifNull": [{"$arrayElemAt": [field + ".captures", index]}, None]}


def integer(value, kind="int"):
    return {"$convert": {"input": value, "to": kind, "onError": None, "onNull": None}}


def remove_suffix(value, suffix):
    return {"$let": {"vars": {"s": value}, "in": {"$cond": [
        {"$eq": [{"$substrCP": ["$$s", {"$max": [0, {"$subtract": [{"$strLenCP": "$$s"}, 1]}]}, 1]}, suffix]},
        {"$substrCP": ["$$s", 0, {"$max": [0, {"$subtract": [{"$strLenCP": "$$s"}, 1]}]}]}, "$$s"]}}}


def build_parse_stages(run_id, batch_id):
    """Retain malformed documents and their reason as well as all nine valid fields."""
    day, month, year = capture("$_t", 0), capture("$_t", 1), capture("$_t", 2)
    hour, minute, second = capture("$_t", 3), capture("$_t", 4), capture("$_t", 5)
    return [
        {"$match": {"run_id": run_id, "batch_id": batch_id}},
        {"$set": {"_raw": remove_suffix(remove_suffix("$raw", "\n"), "\r")}},
        {"$set": {"_ascii": {"$regexMatch": {"input": "$_raw", "regex": r"\A[\x09\x20-\x7f]*\z"}},
                  "_m": {"$regexFind": {"input": "$_raw", "regex": LINE}}}},
        {"$set": {"_t": {"$regexFind": {"input": {"$ifNull": [capture("$_m", 1), ""]}, "regex": TIME}},
                  "_r": {"$regexFind": {"input": {"$trim": {"input": {"$ifNull": [capture("$_m", 2), ""]}, "chars": " \t"}},
                                        "regex": REQUEST, "options": "i"}},
                  "_b": capture("$_m", 4)}},
        {"$set": {"_month": {"$add": [{"$indexOfArray": [MONTHS, {"$toLower": month}]}, 1]},
                  "_byte_digits": {"$regexMatch": {"input": {"$ifNull": ["$_b", "0"]}, "regex": r"\A[0-9]+\z"}},
                  "_bytes": {"$cond": [{"$in": ["$_b", [None, "-"]]}, {"$toLong": 0},
                      integer({"$concat": ["0", {"$ltrim": {"input": "$_b", "chars": "0"}}]}, "long")]}}},
        {"$set": {"_date_text": {"$concat": [year, "-", {"$cond": [{"$lt": ["$_month", 10]}, "0", ""]},
                      {"$toString": "$_month"}, "-", day, " ", hour, ":", minute, ":", second]}}},
        {"$set": {"_date": {"$dateFromString": {"dateString": "$_date_text", "format": "%Y-%m-%d %H:%M:%S",
                                               "timezone": "UTC", "onError": None, "onNull": None}}}},
        {"$set": {"_time_ok": {"$and": [
            {"$ne": ["$_t", None]}, {"$ne": ["$_date", None]}, {"$gte": [integer(year), 1]},
            {"$eq": [{"$dateToString": {"date": "$_date", "format": "%Y-%m-%d %H:%M:%S", "timezone": "UTC"}}, "$_date_text"]},
            {"$lte": [integer(capture("$_t", 7)), 23]}, {"$lte": [integer(capture("$_t", 8)), 59]}]},
                  "_bytes_ok": {"$and": [{"$ne": ["$_bytes", None]}, {"$gte": ["$_bytes", 0]},
                      {"$or": ["$_byte_digits", {"$in": ["$_b", [None, "-"]]}]}]}}},
        {"$set": {"reason": {"$switch": {"branches": [
            {"case": {"$or": [{"$not": ["$_ascii"]}, {"$eq": ["$_m", None]}]}, "then": "invalid_envelope"},
            {"case": {"$not": ["$_time_ok"]}, "then": "invalid_timestamp"},
            {"case": {"$eq": ["$_r", None]}, "then": "invalid_request"},
            {"case": {"$not": ["$_bytes_ok"]}, "then": "invalid_bytes"}], "default": None}}}},
        {"$replaceWith": {"$cond": [{"$eq": ["$reason", None]}, {
            "_id": "$_id", "run_id": "$run_id", "batch_id": "$batch_id", "line_no": "$line_no", "valid": True,
            "host": capture("$_m", 0), "timestamp": "$_date_text",
            "log_date": {"$substrCP": ["$_date_text", 0, 10]}, "log_hour": integer(hour),
            "http_method": {"$toUpper": capture("$_r", 0)}, "resource_path": capture("$_r", 1),
            "protocol_version": capture("$_r", 2), "status_code": integer(capture("$_m", 3)),
            "bytes_transferred": "$_bytes"}, {
            "_id": "$_id", "run_id": "$run_id", "batch_id": "$batch_id", "line_no": "$line_no",
            "valid": False, "reason": "$reason", "raw": "$raw"}]}}
    ]
