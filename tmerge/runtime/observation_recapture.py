"""Retry one certified observation without changing provider request identity."""

from collections.abc import Callable
from dataclasses import dataclass
import json
from time import perf_counter

from . import lifecycle as critical_path
from .inference_handoff import DraftCancelled
from .model_request import canonical, request_digest
from .observations import ObservationUnsettled


DEFAULT_OBSERVATION_RETRIES = {"screenshot": 2, "a11y": 0}


@dataclass(frozen=True)
class ObservationSettings:
    kind: str
    retries: int


def observation_settings(metadata):
    """Resolve a certified observation's retry budget from its tool metadata."""
    kind = metadata.get("observationKind")
    if (not isinstance(kind, str) or kind not in DEFAULT_OBSERVATION_RETRIES
            or metadata.get("readOnlyHint") is not True or metadata.get("sideEffectFree") is not True
            or metadata.get("reinvocable") is not True):
        return None
    retries = metadata.get("observationRetries", DEFAULT_OBSERVATION_RETRIES[kind])
    if type(retries) is not int or retries < 0:
        raise ValueError("observationRetries must be a non-negative integer")
    return ObservationSettings(kind, retries)


@dataclass(frozen=True)
class ObservationSource:
    settings: ObservationSettings
    capture: Callable[[], object]
    accept: Callable[[object], None]


@dataclass(frozen=True)
class Observation:
    source: ObservationSource
    path: tuple[str | int, ...]
    render: Callable[[object], str]
    accept: Callable[[object], None]


@dataclass(frozen=True)
class RecaptureResult:
    payload: str | None
    observation: object
    count: int
    started: float
    seconds: float
    cancelled: bool


def same_outside_observation(payload, expected, path):
    """Compare every request field except the harness-bound observation slot."""
    if len(path) < 3 or path[0] != "messages" or type(path[1]) is not int or path[2] != "content":
        return False

    def without_observation(raw):
        obj = json.loads(raw)
        if obj["messages"][path[1]]["role"] not in ("user", "tool"):
            raise ValueError("Observation must be part of a user or tool receipt")
        owner = obj
        for part in path[:-1]:
            owner = owner[part]
        owner[path[-1]]  # The slot must exist in both requests.
        owner[path[-1]] = None
        return canonical(obj)

    try:
        return without_observation(payload) == without_observation(expected)
    except (ValueError, TypeError, KeyError, IndexError):
        return False


def recapture(payload, expected, observation, *, stop=None):
    """Return an exact observed candidate, or leave the original request intact."""
    retries = observation.source.settings.retries
    if retries == 0 or payload == expected or not same_outside_observation(payload, expected, observation.path):
        return None
    expected_digest = request_digest(expected)
    count, candidate, value = 1, None, None
    cancelled = False
    began = perf_counter()
    with critical_path.phase("recapture"):
        for _ in range(retries):
            if stop is not None and stop.is_set():
                cancelled = True
                break
            count += 1
            try:
                value = observation.source.capture()
                rendered = observation.render(value)
            except ObservationUnsettled:
                # An unsettled attempt never produces a candidate request.
                continue
            except DraftCancelled:
                cancelled = True
                break
            except (OSError, RuntimeError, ValueError, KeyError, TypeError):
                break
            if stop is not None and stop.is_set():
                cancelled = True
                break
            if rendered == expected and request_digest(rendered) == expected_digest:
                candidate = rendered
                break
    return RecaptureResult(candidate, value, count, began, perf_counter() - began, cancelled)
