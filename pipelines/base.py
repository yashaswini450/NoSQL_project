"""Interface used by the controller for each native processing engine."""

from abc import ABC, abstractmethod
import re


class BaseETLPipeline(ABC):
    name = "base"

    def setup(self, run_id):
        """Allocate resources for this unique run without reading raw input.

        Called before timing. An adapter must not delete another run's data.
        """
        if not isinstance(run_id, str) or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", run_id) is None:
            raise ValueError("run_id must contain 1..64 letters, digits, underscores or hyphens")
        self.run_id = run_id
        self._next_batch_id = 1
        self._finalized = False

    def check_batch(self, batch_id, raw_lines):
        """Protect adapter callers from duplicate batches and empty batch IDs."""
        if self._finalized:
            raise ValueError("Cannot add a batch after finalization")
        if type(batch_id) is not int or batch_id != self._next_batch_id:
            raise ValueError(f"Expected batch_id={self._next_batch_id}")
        if not isinstance(raw_lines, list) or not raw_lines:
            raise ValueError("A batch must be a nonempty list of raw lines")

    @abstractmethod
    def process_batch(self, batch_id, raw_lines):
        """Parse and stage one batch of RAW lines inside the engine.
        Parsing must happen here (in the engine), not in main.py.
        raw_lines is a nonempty list of untouched Latin-1 decoded input lines.
        batch_id is sequential from 1. Return an integer malformed count;
        malformed lines contribute to batch size but never to Q1-Q3.
        Retain all batches for global aggregation in finalize().
        """

    @abstractmethod
    def finalize(self):
        """Produce final Q1/Q2/Q3 results across all batches.
        Return {"q1": list[dict], "q2": list[dict], "q3": list[dict]} using
        pipelines.contracts.RESULT_COLUMNS. Return integer counts and bytes,
        ISO date strings, and unrounded numeric error rates. Q2 must rank all
        resources globally, breaking count ties by resource_path ascending.
        Preserve zero-error hours. Native engines must perform the analytics.
        """

    def teardown(self):
        """Close connections. Called after the timer stops."""
