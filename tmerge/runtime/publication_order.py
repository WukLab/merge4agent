"""Race validated publication candidates without publishing a losing branch."""

from concurrent.futures import FIRST_COMPLETED, wait
from dataclasses import dataclass
from statistics import median
from threading import Lock

from tmerge.runtime.inference_handoff import DraftCancelled

from tmerge.runtime.footprints import intersects


EXTRA_CALL_LIMIT = 2


class RaceAdmission:
    """Estimate fork cost from this workspace's own measured allocations."""

    def __init__(self, fill_s, drafts):
        self.seed_s = fill_s / drafts
        self.fork_samples = []

    def observe_fork(self, elapsed):
        self.fork_samples.append(elapsed)

    def estimate(self, primary_s, alternate_s, *, alternate_eligible=True):
        fork_s = median(self.fork_samples) if self.fork_samples else self.seed_s
        # The race is how we resolve uncertainty about which suffix is worse.
        # Use the largest observed redo as a ceiling without trusting the rank.
        savings = max(primary_s, alternate_s) if alternate_eligible else 0.
        cost = 2 * fork_s
        return {"admitted": savings > 0 and savings >= cost, "estimated_savings_s": savings,
                "estimated_fork_cost_s": cost, "staging_fork_median_s": fork_s,
                "primary_dependent_model_s": primary_s, "alternate_dependent_model_s": alternate_s,
                "fork_samples": len(self.fork_samples)}


def dependent_model_time(writer, reader, turns, durations, scope):
    """Count completed decisions after the first observed read that can change."""
    writes = frozenset(key for record in writer.current_entries() for key in scope(record)[1])
    first = next((turn for turn, record in zip(turns, reader.current_entries())
                  if intersects(writes, scope(record)[0])), None)
    return sum(seconds for turn, seconds in durations if turn > first) if first is not None else 0.


def inflight_race_hint(ready, peer, ready_turns, peer_turns, ready_calls, peer_calls, scope, now, fork_cost):
    """Look for a one-decision alternate while the conflicting reply is in flight."""
    ready_entries = tuple((turn, *scope(record)) for turn, record in zip(ready_turns, ready.current_entries()))
    written = frozenset(key for _, _, writes in ready_entries for key in writes)
    # Require the same concrete key in both read receipts and the ready
    # write. Collection/predicate overlap alone is too weak to start a probe.
    shared = written.intersection(key for _, reads, _ in ready_entries for key in reads)
    peer_reads = tuple((turn, shared.intersection(scope(record)[0]))
                       for turn, record in zip(peer_turns, peer.current_entries()))
    read_turn = next((turn for turn, keys in peer_reads if keys), None)
    if read_turn is None:
        return None
    conflict_keys = frozenset(key for _, keys in peer_reads for key in keys)
    ready_read = next(turn for turn, reads, _ in ready_entries if conflict_keys.intersection(reads))
    suffix = [req for req in ready_calls if req["turn"] > ready_read]
    pending = [req for req in peer_calls if req["turn"] > read_turn and "end_s" not in req]
    if len(suffix) != 1 or len(pending) != 1 or "end_s" not in suffix[0] or suffix[0].get("error"):
        return None
    request = suffix[0]
    alternate_s = request.get("recorded_latency_s") or request["end_s"] - request["start_s"]
    pending_s = now - pending[0]["start_s"]
    # The peer's remaining draft time delays the alternate. At its seal the
    # primary may instead pay for another reply at the changed request.
    # Require predicted savings to cover both fork work and the equivalent
    # time of one extra decision. This screens speculative near-ties.
    if pending_s <= 2 * alternate_s + fork_cost:
        return None
    return conflict_keys, pending_s, alternate_s


class RaceBudget:
    """One extra-call allowance for the entire result, including cancelled calls."""

    def __init__(self, limit):
        self.remaining = limit
        self.lock = Lock()

    def reserve(self):
        with self.lock:
            if self.remaining == 0:
                raise DraftCancelled
            self.remaining -= 1


@dataclass
class PublicationBranch:
    first: object
    actor: int
    owner: object
    scope: object
    journal: object
    stop: object
    role: str
    job: object
    started: float


def first_valid(primary, peer_draft, start_alternate):
    """Prefer the first complete guarded branch. An unfinished draft never blocks a winner."""
    if peer_draft is not None:
        wait((primary.job, peer_draft), return_when=FIRST_COMPLETED)
    if primary.job.done() and primary.job.result().error is None:
        return primary
    alternate = start_alternate(peer_draft.result()) if peer_draft is not None else None
    branches = tuple(branch for branch in (primary, alternate) if branch is not None)
    pending = {branch.job for branch in branches}
    while pending:
        _, pending = wait(pending, return_when=FIRST_COMPLETED)
        finished = [branch for branch in branches if branch.job.done() and branch.job.result().error is None]
        if finished:
            return min(finished, key=lambda branch: branch.job.result().finished)
    return None
