"""Model requests and failure boundaries for the branch scheduler."""

from contextlib import contextmanager
from dataclasses import dataclass, field
from threading import Lock
from time import perf_counter

from tmerge.runtime.inference_handoff import DraftCancelled, DraftInference
from tmerge.runtime.model_request import decision_text, request_digest
from tmerge.runtime.observation_recapture import recapture
from tmerge.runtime.model_schema import tool_schema_hash, tool_schema_summary
from tmerge.runtime import lifecycle as timing_path

class Conflict(RuntimeError):
    """An operation or a publication check did not validate."""


def interval_union(intervals):
    total = previous = 0
    for start, end in sorted(intervals):
        total += max(0, end - max(start, previous))
        previous = max(previous, end)
    return total


def model_totals(events):
    def total(key):
        if any(event.get(key) is None for event in events):
            return None
        return sum(event[key] for event in events)

    return {"model_calls": len(events), "tokens_in": total("prompt_tokens"),
            "tokens_out": total("completion_tokens"), "cached_tokens_in": total("cached_prompt_tokens"),
            "model_tokens": total("tokens"),
            "model_wait_s": interval_union((r["start_s"], r["end_s"]) for r in events),
            "model_requests": events, **tool_schema_summary(events)}


@dataclass(frozen=True)
class Grade:
    joint: bool
    per_task: tuple[bool, ...] = ()
    details: dict = field(default_factory=dict)


@dataclass
class Attempt:
    error: str | None = None
    finished: float | None = None
    value: object = None
    trace: list = field(default_factory=list)
    failure_step: tuple[int, int] | None = None
    reused_count: int = 0

    def record_failure_step(self, inference):
        if self.error is not None:
            turns = inference.request_count if isinstance(inference, DraftInference) else inference.turn
            self.failure_step = (len(self.trace), turns)
            self.reused_count = getattr(inference, "reused_count", 0)

    def repeats_failure(self, draft):
        return bool(self.error != "superseded" and self.reused_count and self.failure_step is not None
                    and self.failure_step == draft.failure_step)


class RunModels:
    """Track provider requests by role, including requests later discarded."""

    def __init__(self, provider, start, *, recapture_on_mismatch=False):
        self.provider, self.start = provider, start
        self.lock = Lock()
        self.requests = []
        self.reused_calls = 0
        self.match_seconds = 0.0
        self.match_waits = {}
        self.recapture_on_mismatch = recapture_on_mismatch
        self.observation_recaptures = []

    def connection(self, role, *, ledger=None, speculative=False, stop=None, rewindable=False,
                   wait_source=None, before_fresh=None):
        from tmerge.runtime.inference_handoff import DraftCancelled

        models = self
        tail = role.rsplit(":", 1)[-1]
        actor = int(tail) if tail.isdecimal() else role
        if hasattr(self.provider, "for_trajectory"):
            provider = self.provider.for_trajectory(actor, role)
        else:
            provider = self.provider.for_actor(actor) if hasattr(self.provider, "for_actor") else self.provider

        class Connection:
            turn = 0
            missed = False
            reused_count = 0

            def request(self, payload, *, repair=False, observation=None):
                if stop is not None and stop.is_set():
                    raise DraftCancelled
                turn = self.turn
                self.turn += 1
                digest = request_digest(payload)
                if ledger is not None and not self.missed:
                    result = None
                    match_payload, match_digest = payload, digest
                    if (models.recapture_on_mismatch and observation is not None
                            and observation.source.settings.retries):
                        match_started = perf_counter()
                        expected = ledger.expected_request(turn, wait=not rewindable, stop=stop,
                                                           wait_source=wait_source)
                        models.match_seconds += perf_counter() - match_started
                        if expected is not None and request_digest(expected) != digest:
                            result = recapture(payload, expected, observation, stop=stop)
                            if result is not None:
                                event = dict(role=role, turn=turn, kind=observation.source.settings.kind,
                                             capture_count=result.count, recapture_s=result.seconds,
                                             start_s=result.started - models.start, lane=timing_path.current_lane(),
                                             critical_path_s=None, hit=False, cancelled=result.cancelled)
                                with models.lock:
                                    models.observation_recaptures.append(event)
                                if result.cancelled:
                                    raise DraftCancelled
                                if result.payload is not None:
                                    match_payload, match_digest = result.payload, request_digest(result.payload)
                    match_started = perf_counter()
                    source_turn = turn
                    if speculative:
                        answer = ledger.match_speculative(turn, match_digest, stop, wait_source=wait_source)
                    elif rewindable:
                        answer = ledger.match_ready(turn, match_digest)
                    else:
                        answer = ledger.match(turn, match_digest, payload=match_payload)
                    models.match_seconds += perf_counter() - match_started
                    reuse_turn = getattr(models.provider, "reuse_turn", None)
                    reused = answer is not None and (reuse_turn is None or reuse_turn(
                        actor, role, f"draft:{actor}", source_turn, match_payload))
                    if result is not None and reused:
                        observation.accept(result.observation)
                        with models.lock:
                            event["hit"] = True
                    if reused:
                        with models.lock:
                            models.reused_calls += 1
                            self.reused_count += 1
                        return answer, 0
                self.missed = True
                if before_fresh is not None:
                    before_fresh()
                event = {"role": role, "turn": turn, "sha256": digest, "tool_schema_sha256": tool_schema_hash(payload),
                         "start_s": perf_counter() - models.start}
                if repair:
                    event["repair"] = True
                with models.lock:
                    models.requests.append(event)
                try:
                    if hasattr(provider, "request_with_usage"):
                        reply = (provider.request_cancellable(payload, stop)
                                 if stop is not None and hasattr(provider, "request_cancellable")
                                 else provider.request_with_usage(payload))
                        for field in ("model_id", "prompt_tokens", "completion_tokens", "cached_prompt_tokens",
                                      "reasoning_tokens", "tokens", "replayed", "recorded_latency_s",
                                      "request_digest", "source", "headers_s", "first_token_s", "delivery_elapsed_s",
                                      "cancelled", "cancellation_confirmed", "requested_output_tokens",
                                      "output_limit_reached", "transport_retries", "provider_error"):
                            event[field] = reply.get(field)
                        if stop is not None and stop.is_set():
                            raise DraftCancelled
                        if "provider_usage" in reply:
                            event["provider_usage"] = reply["provider_usage"]
                        if "error" in reply:
                            raise RuntimeError(reply["error"])
                        return decision_text(reply), reply["tokens"]
                    answer, tokens = provider.request(payload)
                    event["tokens"] = tokens
                    return answer, tokens
                except Exception as error:
                    event["error"] = type(error).__name__
                    if isinstance(error, DraftCancelled):
                        event["cancelled"] = True
                    raise
                finally:
                    ended = perf_counter()
                    event["end_s"] = ended - models.start
                    timing_path.record(models.start + event["start_s"], ended, "model")

        connection = Connection()
        connection.accepts_observation = self.recapture_on_mismatch and ledger is not None
        return connection

    def summary(self):
        return {**model_totals(self.requests), "reused_calls": self.reused_calls, "ledger_match_s": self.match_seconds,
                "ledger_wait_s": sum(self.match_waits.values()),
                **({"recapture_on_mismatch": True, "observation_recaptures": self.observation_recaptures}
                   if self.recapture_on_mismatch else {})}


@contextmanager
def charge(phases, key):
    start = perf_counter()
    try:
        yield
    finally:
        phases[key] = phases.get(key, 0) + perf_counter() - start


def attempt_details(attempts, describe=None):
    return {label: {"error": run.error, "finished_s": run.finished, "tool_calls": len(run.trace),
                    **({"accesses": describe(run.trace)} if describe is not None else {})}
            for label, run in attempts.items()}


def access_call(log, owner, actor, stage, call, tool, **options):
    if log is None:
        return tool(owner, call, **options)
    return log.invoke(owner, actor, stage, call, lambda: tool(owner, call, **options))
