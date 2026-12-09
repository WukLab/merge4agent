"""Capture exactly the observation delivered at the tool boundary."""

from math import isfinite
import json
from time import monotonic, sleep

from .replay import response_json


class ObservationUnsettled(TimeoutError):
    """The sampler could not establish a quiet interval for the exposed view."""


def stable_observation(capture, *, project=None, quiet=0.04, interval=0.02, timeout=1.0):
    """Return a canonical, detached view stable over a bounded sampling interval.

    The projection is part of the delivered tool interface. Both original
    execution and replay use this same function before returning the response.
    Equal samples describe the view only, including any background activity
    visible through that view.
    """
    def canonical():
        sample = capture()
        return response_json(sample if project is None else project(sample))

    return json.loads(stable_value(canonical, quiet=quiet, interval=interval, timeout=timeout))


def stable_value(capture, *, quiet, interval, timeout):
    """Wait for equal immutable samples, then return the final sample unchanged."""
    if not all(isfinite(value) and value > 0 for value in (quiet, interval, timeout)) or quiet >= timeout:
        raise ValueError("Expected positive sampling timings and a timeout longer than the quiet interval")
    deadline = monotonic() + timeout
    previous = object()
    while True:
        current = capture()
        now = monotonic()
        if current != previous:
            previous, changed = current, now
        elif now <= deadline and now - changed >= quiet:
            return current
        if now >= deadline:
            raise ObservationUnsettled("The observation did not settle before its deadline")
        sleep(min(interval, deadline - now))
