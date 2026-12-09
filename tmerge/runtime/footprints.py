"""Complete gateway footprints and ordered version checks for private replay."""

from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from hashlib import sha256
from threading import Condition, Lock
from time import perf_counter

from tmerge.runtime import lifecycle as critical_path

from tmerge.runtime.replay import response_json

from tmerge.runtime.write_evidence import EffectMismatch, checked_footprint, unpack, validate_effect


def intersects(left, right):
    # A table or collection covers its descendants, including newly allocated IDs.
    return any(a[:min(len(a), len(b))] == b[:min(len(a), len(b))] for a in left for b in right)


def covered_by(objects, available):
    return all(any(item[:len(scope)] == scope for scope in available) for item in objects)


@dataclass(frozen=True)
class Footprint:
    reads: frozenset = frozenset()
    writes: frozenset = frozenset()
    # The adapter certifies a deterministic, side-effect-free response.
    deterministic: bool = False


class Versions:
    """Versions relative to one frozen base, incremented by certified write effects."""

    def __init__(self):
        self.events = []
        self.complete = True

    def current(self, objects):
        if not self.complete:
            return None
        return tuple((key, tuple(stamp for changed, stamp in self.events if intersects((key,), changed)))
                     for key in sorted(objects))

    def update(self, footprint, digest):
        if footprint is None:
            self.complete = False
        elif footprint.writes:
            self.events.append((footprint.writes, digest))


@dataclass(frozen=True)
class CallRecord:
    call: object
    response: object
    footprint: Footprint | None
    before: object
    digest: str
    pending: bool = False
    effect: object = None


class ToolJournal:
    """A draft's ordered native calls, with a version vector before each call."""

    def __init__(self, *, require_effects=False, critical_lane=None):
        self.critical_lane = critical_lane
        self.versions = Versions()
        self.require_effects = require_effects
        self.entries = []
        self.intent = None
        self.finished = False
        self.changed = Condition()

    def begin(self, call, footprint):
        if footprint is not None and footprint.writes:
            with self.changed:
                before = self.versions.current(footprint.reads | footprint.writes)
                self.intent = CallRecord(call, None, footprint, before, "", pending=True)
                self.changed.notify_all()

    def append(self, call, response, footprint, effect=None):
        footprint = checked_footprint(footprint, effect)
        if self.require_effects and effect is None and footprint is not None and footprint.writes:
            footprint = None
        digest = fingerprint(call, response, effect)
        with self.changed:
            before = (self.versions.current(footprint.reads | footprint.writes)
                      if footprint is not None else None)
            self.entries.append(CallRecord(call, response, footprint, before, digest, effect=effect))
            self.intent = None
            self.versions.update(footprint, digest)
            self.changed.notify_all()

    def update_observation(self, call, response):
        """Record the accepted read receipt before the next tool can run."""
        with self.changed:
            entry = self.entries[-1]
            if (self.finished or entry.call != call or entry.effect is not None
                    or entry.footprint is not None and (entry.footprint.writes or entry.footprint.deterministic)):
                raise ValueError("Only the last nondeterministic read receipt can be replaced")
            self.entries[-1] = replace(entry, response=response, digest=fingerprint(call, response))

    def close(self):
        with self.changed:
            self.finished = True
            self.intent = None
            self.changed.notify_all()

    def at(self, index, *, wait=False, check=lambda: None, pending=False):
        while True:
            with self.changed:
                if index < len(self.entries):
                    return self.entries[index]
                if pending and index == len(self.entries) and self.intent is not None:
                    return self.intent
                if self.finished or not wait:
                    return None
                with critical_path.wait_for(self.critical_lane):
                    self.changed.wait(timeout=0.05)
            check()

    def current_entries(self):
        with self.changed:
            return tuple(self.entries)

    def sealed_footprint(self):
        with self.changed:
            if not self.finished or not self.versions.complete:
                return None
            reads, writes = set(), set()
            for record in self.entries:
                footprint = record.footprint
                if not footprint.writes and not footprint.deterministic:
                    return None
                reads.update(footprint.reads)
                writes.update(footprint.writes)
            return Footprint(frozenset(reads), frozenset(writes))


def fingerprint(call, response, effect=None):
    return sha256(response_json([call.name, call.args, response,
                                 effect.digest if effect is not None else None]).encode()).hexdigest()


def compatible(target, incoming):
    return (incoming.footprint is not None and incoming.before is not None
            and target.current(incoming.footprint.reads | incoming.footprint.writes) == incoming.before)


class TailProfile:
    def __init__(self):
        self.spans = []

    @contextmanager
    def time(self, name):
        start = perf_counter()
        try:
            yield
        finally:
            end = perf_counter()
            self.spans.append((name, start, end))
            phase = "publication" if name == "guarded_write" else "validation"
            critical_path.record(start, end, phase)

    def between(self, start, end):
        return {name: sum(max(0, min(end, right) - max(start, left))
                          for label, left, right in self.spans if label == name)
                for name in ("version_check", "guarded_write", "effect_wait", "receipt_compare")}


def disjoint(left, right):
    return (not intersects(left.writes, right.reads | right.writes)
            and not intersects(right.writes, left.reads))


class RoutedWrites:
    """Execute each certified write once on one private, disposable candidate."""

    def __init__(self, workspace, first):
        self.workspace, self.first = workspace, first
        self.certify = getattr(workspace, "routing_footprint", workspace.tool_footprint)
        self.head = None
        self.pending = [None, None]
        self.counts = [0, 0]
        self.native_s = [0.0, 0.0]
        self.profile = TailProfile()
        self.lock = Lock()

    def invoke(self, actor, owner, call, native):
        if self.workspace.is_read(call):
            if self.counts[actor]:
                raise RuntimeError("Routed write suffix cannot return to private reads")
            result = native(owner, call)
            response, effect = unpack(result)
            proof = self.certify(call, response)
            if effect is not None or proof is None or not proof.deterministic or proof.writes:
                raise RuntimeError("Routed candidate requires certified deterministic reads")
            return result, proof

        prediction = self.workspace.routed_write(call)
        if not prediction:
            raise RuntimeError("Mutation is ineligible for single execution")
        parallel = isinstance(prediction, Footprint)
        if parallel:
            with self.lock:
                peer = self.pending[1 - actor]
                if peer is not None and not disjoint(prediction, peer):
                    raise RuntimeError("Concurrent routed mutations overlap")
                self.pending[actor] = prediction
        begun = perf_counter()
        try:
            result = native(self.head, call, shared=parallel)
            response, _ = unpack(result)
            self.native_s[actor] += perf_counter() - begun
            with self.profile.time("receipt_compare"):
                proof = self.certify(call, response)
                if proof is None or not proof.writes:
                    raise RuntimeError("Routed mutation did not prove its writing scope")
                if parallel and (not covered_by(proof.reads, prediction.reads)
                                 or not covered_by(proof.writes, prediction.writes)):
                    raise RuntimeError("Routed mutation exceeded its declared effects")
            self.counts[actor] += 1
        finally:
            if parallel:
                with self.lock:
                    self.pending[actor] = None
        return result, proof

    def settle(self, journals):
        # The fixed incumbent can be slower than its sibling. Both directions
        # must commute because the physical arrival order can differ.
        with self.profile.time("version_check"):
            if not all(journal.finished and journal.versions.complete for journal in journals):
                return False
            scopes = []
            for journal in journals:
                records = journal.current_entries()
                scopes.append(Footprint(frozenset().union(*(row.footprint.reads for row in records)),
                                        frozenset().union(*(row.footprint.writes for row in records))))
            return disjoint(*scopes)


class ConcurrentRouting(RoutedWrites):
    """Join an already-issued, certified bundle to the earliest eligible draft."""

    def __init__(self, workspace, first):
        super().__init__(workspace, first)
        self.certify = workspace.concurrent_footprint
        self.bundles = [None, None]
        self.cursor = [0, 0]

    def admit(self, actor, owner, calls, journal):
        if (not calls or not journal.versions.complete
                or any(record.footprint is None or record.footprint.writes or not record.footprint.deterministic
                       for record in journal.current_entries())
                or not all(self.workspace.routing_comparator(call) for call in calls)):
            return
        with self.lock:
            if self.head is None:
                self.head, self.first = owner, actor
            self.bundles[actor] = tuple(calls)

    def invoke(self, actor, owner, call, native):
        bundle, position = self.bundles[actor], self.cursor[actor]
        if position >= len(bundle) or call != bundle[position]:
            raise RuntimeError("Concurrent route left its certified bundle")
        # All Calc native mutations use the same checkpoint/UNO lock.
        began = perf_counter()
        result = native(self.head, call)
        self.native_s[actor] += perf_counter() - began
        response, _ = unpack(result)
        with self.profile.time("receipt_compare"):
            proof = self.certify(call, response)
        if proof is None or not proof.writes:
            reason = response.get("concurrent_scope_error") if isinstance(response, dict) else None
            raise RuntimeError(f"Concurrent scope unproved for {call.name}: {reason or 'no receipt'}")
        self.cursor[actor] += 1
        self.counts[actor] += 1
        return result, proof

    def settle(self, journals):
        if sum(bundle is not None for bundle in self.bundles) < 2:
            # Each admitted bundle executed only on its own owner.
            return None
        return self.first if super().settle(journals) else False


class RoutingHandoff:
    """Give the live peer exclusive use of a completed, still-private head."""

    def __init__(self, comparator):
        self.comparator = comparator
        self.changed = Condition()
        self.publication = None
        self.head = None
        self.reason = None
        self.routed = 0
        self.native_suffix = 0
        self.profile = TailProfile()

    def decline(self, reason):
        with self.changed:
            if self.head is None and self.reason is None:
                self.reason = reason
                self.changed.notify_all()

    def offer(self, owner, publication, check):
        with self.changed:
            self.publication = (owner, publication)
            self.changed.notify_all()
            while self.head is None and self.reason is None:
                self.changed.wait(timeout=0.05)
                check()
            return self.head is not None

    def take(self, call, journal, invoke):
        if self.reason is not None:
            return None
        if not self.comparator(call):
            self.decline(f"uncertified-tool:{call.name}")
            return None
        with self.changed:
            offered = self.publication
        if offered is None:
            # Let the independent draft run while the incumbent is still active.
            self.decline("incumbent-active")
            return None
        owner, publication = offered
        for record in journal.current_entries():
            if record.footprint is None or record.footprint.writes or not record.footprint.deterministic:
                self.decline("uncertified-prefix")
                return None
            if not publication.matches(record):
                try:
                    actual, _ = unpack(invoke(owner, record.call, audit=False))
                except RuntimeError:
                    self.decline("observation-unavailable")
                    return None
                if response_json(actual) != response_json(record.response):
                    self.decline("observation-changed")
                    return None
        with self.changed:
            self.head = owner
            self.changed.notify_all()
        return owner

    def invoke(self, call, invoke, *, is_read):
        if is_read:
            return invoke(self.head, call, audit=False)
        if self.reason is None and self.comparator(call):
            with self.profile.time("guarded_write"):
                result = invoke(self.head, call, routing_evidence=True)
            _, effect = unpack(result)
            if effect is not None and effect.digest is not None and not effect.head_only:
                self.routed += 1
            else:
                self.reason = f"uncertified-effect:{call.name}"
                self.native_suffix += 1
            return result
        # The peer already owns the head. Its later calls can continue there
        # in program order even if a write has no transfer comparator.
        if self.reason is None:
            self.reason = f"uncertified-tool:{call.name}"
        self.native_suffix += 1
        return invoke(self.head, call, audit=False)


@dataclass
class TailCounts:
    reads_version_checked: int = 0
    reads_reexecuted: int = 0
    writes_reexecuted: int = 0
    eager_writes: int = 0
    instant_writes: int = 0
    in_flight_writes: int = 0
    validation_s: float = 0
    replay_tool_s: float = 0
    opaque_tools: int = 0


class Publication:
    """Transfer a certified prefix into a private incumbent in trace order."""

    def __init__(self, target, donor, *, certify, apply, is_read, validate_read=None):
        self.target, self.donor = target, donor
        self.certify, self.apply, self.is_read = certify, apply, is_read
        self.validate_read = validate_read
        self.versions, self.counts = Versions(), TailCounts()
        for step in target.current_entries():
            self.versions.update(step.footprint, step.digest)
        self.prefix = []
        self.replay_cursor = 0
        self.profile = TailProfile()

    def matches(self, record):
        began = perf_counter()
        try:
            with self.profile.time("version_check"):
                return compatible(self.versions, record)
        finally:
            self.counts.validation_s += perf_counter() - began

    def transfer(self, invoke, check, *, eager):
        # Whole-trace direct publication prevalidates the entire candidate.
        # Eager publication keeps the validated prefix in the private head
        # and switches to replay at the first unverifiable tool.
        if not self.versions.complete:
            return False
        if not eager:
            simulated = Versions()
            simulated.events = self.versions.events.copy()
            for record in self.donor.current_entries():
                with self.profile.time("version_check"):
                    certified = compatible(simulated, record) and (record.footprint.writes or record.footprint.deterministic)
                if not certified:
                    return False
                simulated.update(record.footprint, record.digest)

        while (record := self.donor.at(len(self.prefix), wait=eager, check=check, pending=eager)) is not None:
            check()
            if not self.matches(record):
                return False
            footprint = record.footprint
            if footprint.writes:
                began = perf_counter()
                executed = []

                def execute(call):
                    result = invoke(call)
                    executed.append(result)
                    return result

                with self.profile.time("guarded_write"):
                    result = execute(record.call) if record.pending else self.apply(record, execute)
                    response, effect = unpack(result)
                self.counts.replay_tool_s += perf_counter() - began
                if record.pending:
                    predicted = record
                    record = self.donor.at(len(self.prefix), wait=True, check=check)
                    if (record is None or record.call != predicted.call or not self.matches(record)
                            or not covered_by(record.footprint.reads, predicted.footprint.reads)
                            or not covered_by(record.footprint.writes, predicted.footprint.writes)):
                        raise RuntimeError("An in-flight private mutation exceeded its guard")
                    self.counts.in_flight_writes += 1
                # Carry the saved receipt forward only with matching evidence.
                # If the call executed natively, its real receipt can instead
                # become the next observation in sequential replay.
                with self.profile.time("receipt_compare"):
                    try:
                        validate_effect(record.effect, effect, tool=record.call.name)
                        if response_json(response) != response_json(record.response):
                            raise EffectMismatch("Direct compare-and-set returned a different receipt")
                    except EffectMismatch:
                        if len(executed) != 1 or executed[0] is not result:
                            # A substituted write cannot be recovered without
                            # restoring the pre-transfer candidate.
                            raise
                        # The guarded native call already executed on the head.
                        # Preserve its real observation and continue from here.
                        self.prefix.append(replace(record, response=response))
                        self.versions.complete = False
                        self.counts.writes_reexecuted += 1
                        return False
                if eager:
                    self.counts.eager_writes += 1
                else:
                    self.counts.instant_writes += 1
            elif footprint.deterministic:
                self.counts.reads_version_checked += 1
            else:
                return False
            self.versions.update(footprint, record.digest)
            self.prefix.append(record)
        return self.donor.finished

    def replay(self, call, invoke, *, version_reads=True):
        position = self.replay_cursor
        self.replay_cursor += 1
        if position < len(self.prefix):
            record = self.prefix[position]
            if call != record.call:
                raise RuntimeError("Continuation diverged inside a previously applied private prefix")
            return record.response
        record = self.donor.at(position)
        if (version_reads and record is not None and call == record.call and record.footprint is not None
                and not record.footprint.writes and record.footprint.deterministic):
            same = self.matches(record)
            if not same and self.validate_read is not None:
                began = perf_counter()
                try:
                    with self.profile.time("version_check"):
                        same = self.validate_read(record)
                finally:
                    self.counts.validation_s += perf_counter() - began
            if same:
                self.counts.reads_version_checked += 1
                return record.response
        began = perf_counter()
        result = invoke(call)
        ended = perf_counter()
        response, effect = unpack(result)
        self.counts.replay_tool_s += ended - began
        proof = checked_footprint(self.certify(call, response), effect)
        self.versions.update(proof, fingerprint(call, response, effect))
        if proof is None:
            self.counts.opaque_tools += 1
        if effect is not None or (proof is not None and proof.writes) or not self.is_read(call):
            self.counts.writes_reexecuted += 1
            self.profile.spans.append(("guarded_write", began, ended))
        else:
            self.counts.reads_reexecuted += 1
        return response
