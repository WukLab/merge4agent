"""An ordered feed of committed writes and their replica operations."""

from dataclasses import dataclass
from threading import Lock


@dataclass(frozen=True)
class Commit:
    writes: dict
    apply: object
    human_edit: bool = False


class PublicationFeed:
    """Track exact values for a workspace with complete, replayable write evidence."""

    def __init__(self):
        self._commits = []
        self._latest = {}
        self._lock = Lock()

    def commit(self, writes, apply, *, human_edit=False):
        with self._lock:
            receipt = Commit(dict(writes), apply, human_edit)
            self._commits.append(receipt)
            self._latest.update(receipt.writes)

    def current(self, reads):
        with self._lock:
            return {obj: self._latest.get(obj, observed) for obj, observed in reads.items()}

    def since(self, cursor):
        with self._lock:
            return tuple(self._commits[cursor:])

    @property
    def version(self):
        with self._lock:
            return len(self._commits)
