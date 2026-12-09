"""Share exact model decisions from a private draft while it is still running."""

from dataclasses import dataclass
from threading import Condition
from time import perf_counter

from . import lifecycle as critical_path
from .model_request import request_digest


class DraftCancelled(RuntimeError):
    """The draft lost its authority to start another inference."""


@dataclass
class _Request:
    digest: str
    payload: str | None
    answer: tuple[str, int] | None = None


class DraftInference:
    """A single producer's ordered model requests and replies.

    Registration is the point at which a call becomes in flight. Cancellation
    fences future registrations. It keeps an in-flight reply accounted for.
    A reply that arrives after cancellation is never delivered to the draft.
    """

    def __init__(self, provider, *, on_divergence=None, match_timings=None, keep_alive=False, keep_payloads=False):
        self._provider = provider
        self._on_divergence = on_divergence
        self._match_timings = match_timings
        self._keep_alive = keep_alive
        self._keep_payloads = keep_payloads or on_divergence is not None
        self._diverged = False
        self._changed = Condition()
        self._requests = []
        self._closed = False
        self._cancelled = False
        self._provider_error = None

    def request(self, payload, *, fetch=None):
        request = _Request(request_digest(payload), payload if self._keep_payloads else None)
        with self._changed:
            if self._cancelled or self._closed:
                raise DraftCancelled
            self._requests.append(request)
            self._changed.notify_all()
        try:
            answer = (self._provider.request if fetch is None else fetch)(payload)
        except BaseException as error:
            with self._changed:
                self._provider_error = error
                self._closed = True
                self._changed.notify_all()
                if self._cancelled and isinstance(error, Exception):
                    raise DraftCancelled from error
            raise
        with self._changed:
            request.answer = answer
            self._changed.notify_all()
            if self._cancelled:
                raise DraftCancelled
        return answer

    @property
    def provider_error(self):
        with self._changed:
            return self._provider_error

    def expected_request(self, turn, *, wait=False, stop=None, wait_source=None):
        """Inspect the prior request without declaring divergence or cancelling its producer."""
        with self._changed:
            def ready():
                return turn < len(self._requests) or self._closed or self._cancelled or self._diverged

            if wait and stop is None:
                self._wait_for_match(ready, "draft_registration_wait", wait_source)
            elif wait:
                with critical_path.wait_for(wait_source):
                    while not ready() and not stop.is_set():
                        self._changed.wait(timeout=.02)
            if stop is not None and stop.is_set():
                raise DraftCancelled
            if not self._cancelled and not self._diverged and turn < len(self._requests):
                return self._requests[turn].payload
            return None

    def match(self, turn, digest, *, payload=None, retain_on_miss=False, wait_source=None):
        """Stop prefix reuse at a miss, optionally keeping the producer alive."""
        with self._changed:
            if self._diverged:
                return None
            self._wait_for_match(lambda: turn < len(self._requests) or self._closed or self._cancelled
                                 or self._diverged, "draft_registration_wait", wait_source)
            reason, expected = "draft-ended", None
            if not self._cancelled and not self._diverged and turn < len(self._requests):
                entry = self._requests[turn]
                if entry.digest == digest:
                    reason = "reply-unavailable"
                    self._wait_for_match(lambda: entry.answer is not None or self._closed or self._cancelled
                                         or self._diverged, "draft_reply_wait", wait_source)
                    if entry.answer is not None and not self._cancelled and not self._diverged:
                        return entry.answer[0]
                else:
                    reason, expected = "request-changed", entry.payload
            notify = not self._diverged and not self._cancelled
            self._diverged = True
            if not (self._keep_alive or retain_on_miss):
                self._cancelled = True
            self._changed.notify_all()
        if self._on_divergence is not None and notify:
            self._on_divergence(turn, reason, expected, payload)
        return None

    def _wait_for_match(self, ready, phase, wait_source):
        if self._match_timings is None:
            self._changed.wait_for(ready)
        elif not ready():
            started = perf_counter()
            with critical_path.wait_for(wait_source):
                self._changed.wait_for(ready)
            self._match_timings[phase] = self._match_timings.get(phase, 0.0) + perf_counter() - started

    def answered_prefix(self):
        """Freeze a finished draft's answered prefix for a restart, without waiting."""
        with self._changed:
            if not self._closed or self._cancelled:
                return None
            prefix = DraftInference(self._provider)
            for entry in self._requests:
                if entry.answer is None:
                    break
                prefix._requests.append(_Request(entry.digest, entry.payload, entry.answer))
            prefix._closed = True
            return prefix if prefix._requests else None

    def match_ready(self, turn, digest):
        """Use an exact, already received reply without waiting or granting draft authority."""
        with self._changed:
            if 0 <= turn < len(self._requests):
                entry = self._requests[turn]
                if entry.digest == digest and entry.answer is not None:
                    return entry.answer[0]
        return None

    def match_recorded(self, turn, digest):
        """Allow a completed exact match after a divergent request."""
        match = self.match_recorded_turn(turn, digest)
        return match[1] if match is not None else None

    def match_recorded_turn(self, turn, digest):
        with self._changed:
            if turn < len(self._requests):
                entry = self._requests[turn]
                if entry.digest == digest and entry.answer is not None:
                    return turn, entry.answer[0]
            return next(((index, entry.answer[0]) for index, entry in enumerate(self._requests)
                         if entry.digest == digest and entry.answer is not None), None)

    def match_speculative(self, turn, digest, stop, *, wait_source=None):
        """Wait for an exact prefix without revoking its producer on a miss."""
        with self._changed:
            while not stop.is_set():
                if turn < len(self._requests):
                    entry = self._requests[turn]
                    if entry.digest != digest:
                        return None
                    if entry.answer is not None:
                        return entry.answer[0]
                if self._closed or self._cancelled:
                    return None
                waiting_on_reply = turn < len(self._requests)
                began = perf_counter() if waiting_on_reply and wait_source is not None and critical_path.current() else None
                self._changed.wait(timeout=.02)
                if began is not None:
                    critical_path.record(began, perf_counter(), "ledger-reply-wait", wait_source)
        raise DraftCancelled

    @property
    def request_count(self):
        with self._changed:
            return len(self._requests)

    def check(self):
        """Fence the next tool boundary after the draft loses authority."""
        with self._changed:
            if self._cancelled:
                raise DraftCancelled

    def cancel(self):
        with self._changed:
            self._cancelled = True
            self._changed.notify_all()

    def close(self):
        with self._changed:
            self._closed = True
            self._changed.notify_all()

    def usage(self):
        with self._changed:
            return len(self._requests), sum(entry.answer[1] for entry in self._requests if entry.answer is not None)
