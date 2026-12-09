"""Track publication-triggered private redos under a single authority."""

from contextlib import ExitStack
from dataclasses import dataclass, field
from statistics import median
from threading import Event

from tmerge.runtime.publication_feed import PublicationFeed

from tmerge.runtime.footprints import ToolJournal, intersects


def recorded_scope(record):
    scope = record.footprint
    return (scope.reads, scope.writes) if scope is not None else ((), ())


def read_scope(journal, scope=recorded_scope):
    return frozenset(key for record in journal.current_entries() for key in scope(record)[0])


def first_changed_turn(records, turns, changed, scope):
    return next((turn for turn, record in zip(turns, records)
                 if intersects(changed, scope(record)[0])), None)


def completed_latency(request):
    if "end_s" not in request or request.get("error") or request.get("cancelled"):
        return None
    return request.get("recorded_latency_s") or request["end_s"] - request["start_s"]






@dataclass
class Redo:
    version: int
    keys: frozenset = frozenset()
    stop: Event = field(default_factory=Event)
    scope: ExitStack = field(default_factory=ExitStack)
    journal: ToolJournal = field(default_factory=lambda: ToolJournal(require_effects=True))
    owner: object = None
    job: object = None
    number: int = 0


class PublicationInvalidation:
    """The authority owns fork leases, invalidates redos and admits their results."""

    def __init__(self, journals, fork, launch, notify, clock, original_stops, *, scope=recorded_scope):
        self.journals, self.fork, self.launch = journals, fork, launch
        self.notify, self.clock = notify, clock
        self.feed = PublicationFeed()
        self.unknown = 0
        self.active = {}
        self.tried = {}
        self.published = set()
        self.original_stops = original_stops
        self.starts = []
        self.commits = []
        self.scope = scope
        self.prediction_s = 0.
        self.cancellations = 0
    def changed_since(self, scope, version):
        return any(intersects(scope, change.writes) for change in self.feed.since(version))

    def consider(self, actor, head):
        original = self.journals[actor]
        if actor in self.active or self.tried.get(actor) == self.feed.version:
            return
        if actor in self.published or original.finished:
            return
        # Incomplete receipts can contain positive access evidence. They
        # still invalidate older candidates and never certify any transfer.
        start = max(0, self.unknown - 1)
        relevant = self.feed.since(start)
        if not relevant:
            return
        reads = read_scope(original, self.scope)
        changed, trigger = set(), None
        for version, receipt in enumerate(relevant, start + 1):
            overlap = {key for key in receipt.writes if intersects(reads, (key,))}
            if overlap:
                changed.update(overlap)
                trigger = version
        if trigger is None:
            return
        redo = Redo(self.feed.version, frozenset(changed))
        self.tried[actor] = redo.version
        commit = self.commits[trigger - 1]
        scheduled = self.clock()
        try:
            redo.owner = self.fork(head, redo.scope)
            self.starts.append({"actor": actor, "version": redo.version, "started_s": self.clock(),
                                "scheduled_s": scheduled, "trigger_actor": commit["actor"],
                                "trigger_version": trigger, "peer_commit_s": commit["time_s"],
                                "redo_number": len(self.starts) + 1})
            redo.number = len(self.starts)
            redo.job = self.launch(redo, actor, redo.number)
        except (OSError, RuntimeError):
            redo.scope.close()
            return
        self.active[actor] = redo
        redo.job.add_done_callback(lambda _: self.notify(("redo", actor, redo)))

    def cancel(self, redo):
        if not redo.stop.is_set():
            redo.stop.set()
            self.cancellations += 1

    def commit(self, actor, head, journal, *, reconsider=True):
        self.published.add(actor)
        self.original_stops[actor].set()
        records = journal.current_entries()
        writes = {key: None for record in records for key in self.scope(record)[1]}
        self.commits.append({"actor": actor, "time_s": self.clock()})
        self.feed.commit(writes, None)
        if any(record.footprint is None for record in records):
            self.unknown = self.feed.version
        for other, redo in self.active.items():
            if (other == actor or redo.version < self.unknown
                    or intersects(writes, read_scope(self.journals[other], self.scope) | read_scope(redo.journal, self.scope))):
                self.cancel(redo)
        if reconsider:
            for other in range(len(self.journals)):
                self.consider(other, head)

    def release(self, actor, redo):
        if self.active.get(actor) is redo:
            self.active.pop(actor)
        redo.scope.close()


    def stop(self):
        for stop in self.original_stops:
            stop.set()
        for redo in self.active.values():
            self.cancel(redo)

    def close(self):
        for actor, redo in tuple(self.active.items()):
            self.release(actor, redo)
