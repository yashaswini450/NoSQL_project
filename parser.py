"""Shared log contract. Hadoop calls this parser inside its parsing task.

MongoDB implements the same contract with native aggregation expressions.
"""
import re
from dataclasses import dataclass
from datetime import datetime
from typing import Optional

PARSER_VERSION = "nasa-log-v2"
MAX_BYTES = 2**63 - 1
MONTHS = ["jan", "feb", "mar", "apr", "may", "jun",
          "jul", "aug", "sep", "oct", "nov", "dec"]

LINE_RE = re.compile(r'''
    ^(?P<host>\S+)[ \t]+\S+[ \t]+\S+[ \t]+
    \[(?P<timestamp>[^\]]+)\][ \t]+"(?P<request>.*)"[ \t]+
    (?P<status>[0-9]{3})(?:[ \t]+(?P<bytes>[^ \t]+))?[ \t]*$
''', re.VERBOSE)
TIMESTAMP_RE = re.compile(r'''
    ^(?P<day>[0-9]{2})/(?P<month>[A-Za-z]{3})/(?P<year>[0-9]{4}):
    (?P<hour>[0-9]{2}):(?P<minute>[0-9]{2}):(?P<second>[0-9]{2})[ ]
    (?P<offset>[+-][0-9]{4})$
''', re.VERBOSE)
REQUEST_RE = re.compile(
    r'^(?P<method>[A-Za-z]+)[ \t]+(?P<resource>.+?)'
    r'(?:[ \t]+(?P<protocol>HTTP/[0-9]+\.[0-9]+))?$', re.IGNORECASE)


@dataclass(frozen=True)
class ParseOutcome:
    record: Optional[dict]
    reason: Optional[str] = None


def _parse_timestamp(text):
    """Validate the offset, but derive date/hour in the recorded local time."""
    match = TIMESTAMP_RE.fullmatch(text)
    if match is None:
        raise ValueError("invalid_timestamp")
    values = match.groupdict()
    offset = values["offset"]
    if int(offset[1:3]) > 23 or int(offset[3:5]) > 59:
        raise ValueError("invalid_timestamp")
    try:
        month = MONTHS.index(values["month"].lower()) + 1
        return datetime(int(values["year"]), month, int(values["day"]),
                        int(values["hour"]), int(values["minute"]), int(values["second"]))
    except ValueError:
        raise ValueError("invalid_timestamp") from None


def _parse_bytes(text):
    if text in (None, "-"):
        return 0
    if re.fullmatch(r"[0-9]+", text) is None:
        raise ValueError("invalid_bytes")
    significant_digits = text.lstrip("0") or "0"
    if len(significant_digits) > 19 or int(significant_digits) > MAX_BYTES:
        raise ValueError("invalid_bytes")
    return int(significant_digits)


def parse_line_with_reason(line):
    """Return either nine fields or one malformed reason; never silently drop a line."""
    raw = line.removesuffix("\n").removesuffix("\r")
    if not raw.isascii() or any(ord(c) < 32 and c != "\t" for c in raw):
        return ParseOutcome(None, "invalid_envelope")
    envelope = LINE_RE.fullmatch(raw)
    if envelope is None:
        return ParseOutcome(None, "invalid_envelope")
    try:
        timestamp = _parse_timestamp(envelope["timestamp"])
        request = REQUEST_RE.fullmatch(envelope["request"].strip(" \t"))
        if request is None:
            raise ValueError("invalid_request")
        size = _parse_bytes(envelope["bytes"])
    except ValueError as error:
        return ParseOutcome(None, str(error))
    return ParseOutcome({
        "host": envelope["host"],
        "timestamp": timestamp.isoformat(sep=" ", timespec="seconds"),
        "log_date": timestamp.date().isoformat(),
        "log_hour": timestamp.hour,
        "http_method": request["method"].upper(),
        "resource_path": request["resource"],
        "protocol_version": request["protocol"],
        "status_code": int(envelope["status"]),
        "bytes_transferred": size,
    })


def parse_line(line):
    """Compatibility entry point for callers that only need a record or None."""
    return parse_line_with_reason(line).record


class ParseStats:
    def __init__(self):
        self.total = self.valid = self.malformed = 0

    def record(self, parsed):
        self.total += 1
        if parsed is None:
            self.malformed += 1
        else:
            self.valid += 1

    def __repr__(self):
        return f"ParseStats(total={self.total}, valid={self.valid}, malformed={self.malformed})"
