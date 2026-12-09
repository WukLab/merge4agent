"""Buffered, scope-local version evidence from agent and publication tool calls."""

from collections import defaultdict
from contextvars import ContextVar
from dataclasses import dataclass, field
from hashlib import sha256
from itertools import count
from itertools import groupby
from time import perf_counter_ns

from tmerge.runtime.replay import response_json

from tmerge.runtime.write_evidence import unpack
from tmerge.runtime.footprints import Footprint, intersects


@dataclass
class Accesses:
    reads: dict = field(default_factory=dict)
    writes: dict = field(default_factory=dict)
    unknown_read: bool = False
    unknown_write: bool = False

    @classmethod
    def scoped(cls, reads=(), writes=(), **limits):
        return cls(dict.fromkeys(reads), dict.fromkeys(writes, (None, None)), **limits)


def digest(value):
    return sha256(response_json(value).encode()).hexdigest()


@dataclass
class Call:
    scope: int
    actor: int | None
    stage: str
    name: str
    started: int
    ended: int = 0
    point: int | None = None
    reply: object = None
    footprint: Footprint | None = None
    evidence: Accesses | None = None
    failed: bool = False

    @property
    def window(self):
        if self.point is not None:
            return self.point, self.point
        return self.started, self.ended


_current = ContextVar("access_log_call", default=None)


def native_accesses(evidence=None, *, ordered=False):
    """Expose native metadata on a side channel, outside the model's reply."""
    if (entry := _current.get()) is not None:
        if ordered and entry.name != "batch":
            # Take this timestamp while holding the existing state lock.
            entry.point = perf_counter_ns()
        if evidence is not None:
            entry.evidence = evidence


def access_logging():
    return _current.get() is not None


def shared_tool_order(events):
    """Summarize shared-workspace effects without inventing task commits."""
    def window(event):
        point = event["point_ns"]
        return (point, point) if point is not None else (event["start_ns"], event["end_ns"])

    calls = [row for row in events if row["stage"] == "actor" and row["actor"] is not None and not row["failed"]]
    calls.sort(key=window)
    windows = [window(row) for row in calls]
    return {
        "observed_tool_actor_sequence": [actor for actor, _ in groupby(row["actor"] for row in calls)],
        "observed_write_actor_sequence": [actor for actor, _ in groupby(
            row["actor"] for row in calls if row["writes"] or row["unknown_write"])],
        "overlapping_tool_windows": any(a[1] > b[0] for a, b in zip(windows, windows[1:])),
    }


class AccessLog:
    def __init__(self, *, origin_ns=None, exclude=None):
        self.origin = perf_counter_ns() if origin_ns is None else origin_ns
        self.exclude = exclude
        self._ids = count(1)
        self._scopes = {}
        self._calls = []

    def scope(self, owner):
        # Use the native owner identity across Python wrappers of a checkpoint.
        native = getattr(owner, "checkpoint", owner)
        name = getattr(native, "name", None)
        key = (type(native), name) if isinstance(name, str) else id(native)
        if key not in self._scopes:
            # Retain anonymous owners so a recycled Python ID cannot alias.
            candidate = (next(self._ids), native)
            return self._scopes.setdefault(key, candidate)[0]
        return self._scopes[key][0]

    def invoke(self, owner, actor, stage, call, execute, *, footprint=None):
        if self.exclude is not None and self.exclude(call):
            return execute()
        entry = Call(self.scope(owner), actor, stage, call.name, perf_counter_ns(), footprint=footprint)
        token = _current.set(entry)
        try:
            result = execute()
            entry.reply = unpack(result)[0]
            return result
        except BaseException:
            entry.failed = True
            raise
        finally:
            entry.ended = perf_counter_ns()
            _current.reset(token)
            self._calls.append((entry, call))

    @staticmethod
    def evidence(workspace, entry, call):
        if entry.failed:
            # A failed receipt can follow a partial native mutation.
            return Accesses(unknown_read=True, unknown_write=True)
        if entry.evidence is not None:
            return entry.evidence
        try:
            if entry.stage == "rank-view":
                # Rank projection can undo and redo native writes. Keep the
                # declared scopes without inferring a live version order.
                return Accesses.scoped(entry.footprint.reads, entry.footprint.writes,
                                       unknown_read=True, unknown_write=True)
            native = getattr(workspace, "access_evidence", None)
            observed = native(call, entry.reply) if native is not None else None
            if observed is not None:
                return observed
            footprint = entry.footprint
            if footprint is None and hasattr(workspace, "tool_footprint"):
                footprint = workspace.tool_footprint(call, entry.reply)
            if footprint is not None:
                return Accesses.scoped(footprint.reads, footprint.writes)
        except (KeyError, ValueError, TypeError, IndexError, AttributeError):
            # An unrecognized receipt is a coverage hole.
            pass
        return Accesses(unknown_read=True, unknown_write=True)

    def report(self, workspace):
        started = perf_counter_ns()
        calls = sorted(self._calls, key=lambda item: item[0].window)
        timeline = [(entry, self.evidence(workspace, entry, call)) for entry, call in calls]
        scopes = defaultdict(list)
        writes = defaultdict(list)
        for index, (entry, evidence) in enumerate(timeline, 1):
            if evidence.unknown_write:
                scopes[entry.scope].append(index)
            for obj in evidence.writes:
                writes[entry.scope, obj].append(index)

        def seen(entry, index, obj, before_hash):
            lo, hi = entry.window
            previous_end = latest_start = latest_end = -1
            version = 0
            for other in writes[entry.scope, obj]:
                if index == other:
                    continue
                writer, _ = timeline[other - 1]
                left, right = writer.window
                if left > hi:
                    continue
                if right > lo:
                    return None
                if right >= latest_end:
                    previous_end = latest_end
                    latest_start, latest_end, version = left, right, other
                else:
                    previous_end = max(previous_end, right)
            if version and previous_end >= latest_start:
                return None
            for other in scopes[entry.scope]:
                if other in (index, version):
                    continue
                writer, _ = timeline[other - 1]
                left, right = writer.window
                if left <= hi and right >= latest_start:
                    return None
            if version and before_hash is not None:
                prior = timeline[version - 1][1].writes[obj][1]
                if prior is not None and prior != before_hash:
                    return None
            return version

        output = []
        for index, (entry, evidence) in enumerate(timeline, 1):
            reads, updates = [], []
            for obj, observed in sorted(evidence.reads.items(), key=lambda item: str(item[0])):
                version = None if entry.stage == "rank-view" else seen(entry, index, obj, observed)
                reads.append([obj, version, version, observed, observed])
            for obj, (old, new) in sorted(evidence.writes.items(), key=lambda item: str(item[0])):
                version = None if entry.stage == "rank-view" else seen(entry, index, obj, old)
                updates.append([obj, version, None if entry.stage == "rank-view" else index, old, new])
            output.append({
                "id": index, "workspace": entry.scope, "actor": entry.actor,
                "stage": entry.stage, "tool": entry.name,
                "start_ns": entry.started - self.origin, "end_ns": entry.ended - self.origin,
                "point_ns": None if entry.point is None else entry.point - self.origin,
                "reads": reads, "writes": updates, "unknown_read": evidence.unknown_read,
                "unknown_write": evidence.unknown_write, "failed": entry.failed,
            })
        return {"access_log_schema": 1, "access_log": output,
                "access_log_calls": len(output), "access_log_finalize_s": (perf_counter_ns() - started) / 1e9}

    def draft_overlap(self, workspace, publisher, peer):
        """Check finished accesses at a two-actor publication boundary."""
        writes, reads = set(), set()
        unknown = False
        for entry, call in list(self._calls):
            if entry.stage != "draft" or entry.actor not in (publisher, peer):
                continue
            evidence = self.evidence(workspace, entry, call)
            if entry.actor == publisher:
                writes.update(key for key, (old, new) in evidence.writes.items() if old != new or old is None)
                unknown |= evidence.unknown_write
            else:
                reads.update(evidence.reads)
                unknown |= evidence.unknown_read
        return {"observed_overlap": intersects(writes, reads), "unknown_access": unknown}

    def draft_accesses(self, workspace, actor):
        """Collect finished draft evidence for a scheduling hint only."""
        reads, writes = set(), set()
        unknown = False
        for entry, call in list(self._calls):
            if entry.stage == "draft" and entry.actor == actor:
                evidence = self.evidence(workspace, entry, call)
                # An unversioned table marker can mean a predicate read
                # whose returned rows are also logged. Prefer the observed
                # rows for the heuristic. Validation still uses all inputs.
                reads.update(obj for obj, value in evidence.reads.items()
                             if value is not None or not evidence.unknown_read)
                writes.update(obj for obj, (old, new) in evidence.writes.items() if old != new)
                unknown |= ((evidence.unknown_read and not evidence.reads)
                            or (evidence.unknown_write and not evidence.writes))
        return Footprint(frozenset(reads), frozenset(writes)), unknown
