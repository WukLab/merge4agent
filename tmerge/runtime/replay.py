"""Publish private executions and validate stale attempts by replaying their tool calls."""

from __future__ import annotations

from collections import deque
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field, replace
import json
from itertools import groupby
import logging
from threading import Condition, Lock, get_ident
from time import perf_counter
from typing import Generic, TypeVar
from uuid import uuid4

from tmerge.gateway import AuthorityBlocked, PublicationIndeterminate, Status, Unsupported

from .lifecycle import span as effect_span, timed as effect_timed
from .merge_order import MergeOrder
from .rules import StagedMerge


Owner = TypeVar("Owner")
Observation = TypeVar("Observation")
logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ToolCall:
    name: str
    args: tuple = ()


@dataclass(frozen=True)
class Execution:
    responses: tuple
    mismatch: int | None
    timings: dict[str, float]
    rejection: str | None = None


class ToolRejected(ValueError):
    """An application explicitly rejected a call against its current state."""

class SnapshotRejected(ToolRejected):
    """A required before-image could not be obtained before tool execution."""


def response_json(value):
    return json.dumps(value, sort_keys=True, allow_nan=False)


def run_trace(calls, invoke, expected=None) -> Execution:
    """Compare JSON responses exactly and stop before issuing the next call on a mismatch."""
    if expected is not None and len(expected) != len(calls):
        raise ValueError("A replay requires one recorded response per call")
    responses = []
    invoke_seconds = validation_seconds = 0.0
    mismatch = None
    rejection = None
    for index, call in enumerate(calls):
        started = perf_counter()
        try:
            response = invoke(call)
        except ToolRejected as exc:
            invoke_seconds += perf_counter() - started
            mismatch, rejection = index, str(exc)
            break
        invoke_seconds += perf_counter() - started
        started = perf_counter()
        serialized = response_json(response)
        responses.append(json.loads(serialized))
        if expected is not None and serialized != response_json(expected[index]):
            mismatch = index
        validation_seconds += perf_counter() - started
        if mismatch is not None:
            break
    return Execution(tuple(responses), mismatch, {
        "tool_execution_s": invoke_seconds,
        "response_validation_s": validation_seconds,
    }, rejection=rejection)


def run_segmented_trace(calls, expected, owns_call, owned, execute):
    """Preserve order and stop even if an executor omits a mismatch."""
    if expected is not None and len(expected) != len(calls):
        raise ValueError("A replay requires one recorded response per call")
    measured, responses = {}, []
    for special, group in groupby(calls, key=owns_call):
        batch = tuple(group)
        offset = len(responses)
        wanted = None if expected is None else expected[offset:offset + len(batch)]
        execution = run_trace(batch, owned, wanted) if special else execute(batch, wanted)
        if len(execution.responses) > len(batch):
            raise RuntimeError("A trace segment returned too many responses")
        for name, elapsed in execution.timings.items():
            measured[name] = measured.get(name, 0) + elapsed
        for index, response in enumerate(execution.responses):
            responses.append(response)
            if wanted is not None and response_json(response) != response_json(wanted[index]):
                return Execution(tuple(responses), offset + index, measured)
        if execution.rejection is not None and execution.mismatch == len(execution.responses) < len(batch):
            return Execution(tuple(responses), offset + execution.mismatch, measured, rejection=execution.rejection)
        if execution.mismatch is not None or execution.rejection is not None or len(execution.responses) != len(batch):
            raise RuntimeError("A trace segment returned an incomplete or inconsistent result")
    return Execution(tuple(responses), None, measured)


@dataclass(frozen=True)
class Generation(Generic[Owner]):
    number: int
    owner: Owner


@dataclass
class _Head(Generic[Owner]):
    generation: Generation[Owner]
    scope: ExitStack
    pins: int = 0
    capture_lock: Lock = field(default_factory=Lock)
    captured: bool = False
    observation: object = None


@dataclass
class Attempt(Generic[Owner]):
    base: Generation[Owner]
    draft: Owner
    fork_seconds: float
    _authority: object = field(repr=False)
    _scope: ExitStack = field(repr=False)
    task_id: str | None = None
    task_generation: int | None = None
    merge_policy: str = "auto"
    _base_snapshot: object = field(default=None, repr=False)
    _publication: str | None = field(default=None, repr=False)
    _lock: Lock = field(default_factory=Lock, repr=False)
    _calls: tuple[tuple[str, str], ...] = ()
    _responses: tuple[str, ...] | None = None
    _closed: bool = False
    _sealed: Cut[Owner] | None = field(default=None, repr=False)
    _parent: Cut[Owner] | None = field(default=None, repr=False)

    @property
    def closed(self):
        return self._closed

    @property
    def publication(self):
        return self._publication


@dataclass(eq=False)
class Cut(Generic[Owner]):
    parent: Attempt[Owner] = field(repr=False)
    _published: Generation[Owner] | None = field(default=None, init=False, repr=False)


@dataclass(frozen=True)
class Publication(Generic[Observation]):
    status: Status
    observation: Observation | None = None
    mismatch: int | None = None
    replays: int = 0
    timings: dict[str, float] = field(default_factory=dict)
    method: str | None = None
    publication: str | None = None
    effects: tuple = ()
    detail: str = ""
    committed: bool | None = False


class AttemptSuperseded(ValueError):
    """The task or its parent was superseded while the attempt was open."""


class MergeConflict(Exception):
    """A staged rule proved that the attempt cannot publish on this head."""

    def __init__(self, detail, observation=None, mismatch=None):
        super().__init__(detail)
        self.mismatch = mismatch
        self.observation = observation


class ObservedConflict(MergeConflict):
    """A strategy confirmed a recorded observation changed on the current head."""

    def __init__(self, mismatch, observation):
        super().__init__(f"Recorded observation {mismatch} changed", observation, mismatch)


class ReplayCoordinator(Generic[Owner, Observation]):
    """An exclusive authority over checkpoint handles.

    The harness supplies a context-managed fork, a trace executor and a fresh
    observation function. All trace calls must keep effects inside their fork.
    The initial owner is borrowed. Promoted owners are released after they are
    retired and their last reader or fork has finished using them.
    """

    def __init__(self, owner, *, fork, execute, observe, strategies=None, rules=(), effects=None,
                 capture_base=None, fork_for_capture=None):
        """Strategies stage a private candidate or raise Unsupported to request replay.

        Only trusted drivers may register strategies. A strategy can read the head
        and draft, and can modify only a new, independently owned checkpoint.
        ObservedConflict requires a confirmed change to a recorded response.
        ``fork_for_capture`` can isolate just the components read by ``capture_base``.
        Pass ``observe=None`` when the caller only needs a conflict status.
        """
        self.fork = fork
        self._effects = effects
        self.execute = execute if effects is None else effects.executor(execute)
        self.observe = observe
        self.capture_base = capture_base
        self.fork_for_capture = fork if fork_for_capture is None else fork_for_capture
        self._merge_order = MergeOrder(rules, strategies)
        self._history = []
        self._authority = object()
        self._condition = Condition()
        self._queue = deque()
        generation = effects.open(owner) if effects is not None else 0
        self._head = _Head(Generation(generation, owner), ExitStack())
        self._editing_head = None
        self._indeterminate_publication = None
        self._indeterminate_checkpoint = ExitStack()
        self._tasks = {}
        self._active = {}
        self.cleanup_errors: list[str] = []

    def close(self):
        with self._publication_slot():
            with self._condition:
                head, self._head = self._head, None
                dispose = head is not None and head.pins == 0
        try:
            if dispose:
                head.scope.close()
        finally:
            try:
                self._indeterminate_checkpoint.close()
            except Exception as exc:
                self.cleanup_errors.append(str(exc))

    def _require_resolved(self):
        if self._indeterminate_publication is not None:
            raise AuthorityBlocked(f"Publication {self._indeterminate_publication} is indeterminate. Reopen the authority.")

    @contextmanager
    def _pin_head(self):
        with self._condition:
            self._require_resolved()
            if self._editing_head:
                raise AuthorityBlocked("An exclusive edit of the checkpoint is in progress")
            head = self._head
            if head is None:
                raise RuntimeError("The checkpoint authority is closed")
            head.pins += 1
        try:
            yield head
        finally:
            with self._condition:
                head.pins -= 1
                dispose = head.pins == 0 and head is not self._head
            if dispose:
                try:
                    head.scope.close()
                except Exception as exc:
                    # Publication already succeeded. The backend can retry cleanup.
                    self.cleanup_errors.append(str(exc))

    @contextmanager
    def read_head(self):
        """Pin a borrowed handle. Readers must leave the checkpoint unchanged."""
        with self._pin_head() as head:
            yield head.generation.owner

    @contextmanager
    def edit_head(self, backup, restore, *, expected_generation):
        """Edit an owned head exclusively with an independently restorable backup.

        Entering backup must leave the live owner unchanged. Restore must yield
        an independently owned replacement. Readers and forks are excluded
        until success or rollback, and publishers queue behind this edit.
        A caller that staged a backup can bind it to the expected publication.
        """
        if self._effects is not None or self._merge_order.keeps_history:
            raise ValueError("In-place edits require a fork-contained promotion authority")
        with self._publication_slot():
            with self._condition:
                self._require_resolved()
                head = self._head
                if head is None or head.generation.number == 0 or head.pins:
                    raise AuthorityBlocked("In-place replay requires an owned, unpinned head")
                if head.generation.number != expected_generation:
                    raise AuthorityBlocked("The prepared rollback generation is no longer the head")
                self._editing_head = get_ident()
            saved = ExitStack()
            try:
                generation = head.generation
                checkpoint = saved.enter_context(backup(generation.owner))
                try:
                    yield generation.owner
                except BaseException as edit_error:
                    try:
                        with ExitStack() as recovered:
                            owner = recovered.enter_context(restore(checkpoint))
                            if owner is generation.owner:
                                raise ValueError("Rollback must supply an independently owned checkpoint")
                            with self._condition:
                                self._head = _Head(Generation(generation.number, owner), recovered.pop_all())
                    except BaseException as restore_error:
                        with self._condition:
                            self._indeterminate_publication = "in-place rollback"
                            self._indeterminate_checkpoint = saved.pop_all()
                        failure = PublicationIndeterminate("In-place rollback failed")
                        failure.add_note(f"Original edit failed: {edit_error}")
                        raise failure from restore_error
                    else:
                        try:
                            head.scope.close()
                        except Exception as exc:
                            self.cleanup_errors.append(str(exc))
                    raise
                else:
                    with self._condition:
                        self._head = _Head(Generation(generation.number + 1, generation.owner),
                                           head.scope.pop_all())
            finally:
                try:
                    saved.close()
                except Exception as exc:
                    self.cleanup_errors.append(str(exc))
                finally:
                    with self._condition:
                        self._editing_head = None

    @effect_timed("conflict_observation")
    def _observe_head(self, owner):
        # A failed observation may leave work running inside a checkpoint.
        with self.fork(owner) as view:
            return self.observe(view)

    def _conflict(self, owner, timings, *, mismatch=None, replays=0, detail="", observation=None):
        if observation is None and self.observe is not None:
            try:
                observation = self._observe_head(owner)
            except Exception as exc:
                failed = f"Could not observe the current head ({type(exc).__name__})"
                logger.warning("%s", failed)
                detail = f"{detail}. {failed}" if detail else failed
        return Publication(Status.CONFLICT, observation, mismatch, replays, timings, detail=detail)

    def _capture_base(self, head):
        with head.capture_lock:
            if not head.captured:
                try:
                    # A document export can change application memory and
                    # caches. Keep that work off the attempt and the head.
                    with self.fork_for_capture(head.generation.owner) as view:
                        observation = self.capture_base(view)
                except Unsupported:
                    pass
                except (AuthorityBlocked, PermissionError):
                    raise
                except Exception as exc:
                    logger.warning("Base observation failed at generation %d (%s)",
                                   head.generation.number, type(exc).__name__)
                else:
                    head.observation = observation
                head.captured = True
            return head.observation

    @contextmanager
    def begin(self, *, task_id=None, task_generation=None, parent=None, merge_policy="auto"):
        if task_id is not None and (not isinstance(task_id, str) or not task_id):
            raise ValueError("Expected a nonempty task ID")
        if task_generation is not None and (task_id is None or type(task_generation) is not int):
            raise ValueError("A task generation requires a task ID and an integer")
        if not self._merge_order.knows(merge_policy):
            raise ValueError("Unknown merge policy")
        with self._condition:
            generation = self._tasks.get(task_id, 0) if task_id is not None else None
            if task_generation is not None and generation != task_generation:
                raise AttemptSuperseded("Task generation is no longer current")
        with ExitStack() as scope:
            started = perf_counter()
            base_snapshot = None
            if parent is None:
                with self._pin_head() as head:
                    base = head.generation
                    draft = scope.enter_context(self.fork(base.owner))
                    if self.capture_base is not None and self._merge_order.needs_base_snapshot(merge_policy):
                        base_snapshot = self._capture_base(head)
            else:
                source = parent.parent
                with self._use_attempt(source):
                    self._check_attempt(source)
                    if (source._sealed is not parent or task_id is None
                            or any(task_id == ancestor.task_id for ancestor in self._lineage(source))):
                        raise ValueError("Expected a sealed parent and a task ID distinct from its ancestors")
                    base = source.base
                    draft = scope.enter_context(self.fork(source.draft))
            attempt = Attempt(base, draft, perf_counter() - started, self._authority, scope,
                              task_id=task_id, task_generation=generation, merge_policy=merge_policy,
                              _base_snapshot=base_snapshot,
                              _publication=uuid4().hex if self._effects is not None else None, _parent=parent)
            with self._activate(attempt):
                yield attempt

    @contextmanager
    def begin_siblings(self, count, *, fork_siblings, merge_policy="promotion"):
        """Begin sibling attempts from one native capture.

        The batch driver installs each child's disposer in its corresponding
        scope and returns the child owners in the same order. The authority
        can transfer any promoted child's scope to the head independently.
        """
        if type(count) is not int or count < 2:
            raise ValueError("A sibling batch requires at least two attempts")
        if not self._merge_order.knows(merge_policy):
            raise ValueError("Unknown merge policy")
        with ExitStack() as group:
            scopes = tuple(group.enter_context(ExitStack()) for _ in range(count))
            started = perf_counter()
            with self._pin_head() as head:
                drafts = tuple(fork_siblings(head.generation.owner, scopes))
                base = head.generation
                if len(drafts) != count:
                    raise ValueError("The fork batch returned the wrong number of siblings")
                base_snapshot = None
                if self.capture_base is not None and self._merge_order.needs_base_snapshot(merge_policy):
                    base_snapshot = self._capture_base(head)
            fork_seconds = perf_counter() - started
            attempts = tuple(
                group.enter_context(self._activate(Attempt(
                    base, draft, fork_seconds, self._authority, scope, merge_policy=merge_policy,
                    _base_snapshot=base_snapshot, _publication=uuid4().hex if self._effects is not None else None,
                ))) for draft, scope in zip(drafts, scopes)
            )
            yield attempts

    @contextmanager
    def _activate(self, attempt):
        with self._condition:
            if self._head is None:
                raise ValueError("Authority closed during the fork")
            if not self._current(attempt):
                raise AttemptSuperseded("Task or parent generation changed during the fork")
            self._active[id(attempt)] = attempt
        try:
            yield attempt
        finally:
            with attempt._lock:
                attempt._closed = True
                with self._condition:
                    self._active.pop(id(attempt), None)
                attempt._scope.close()

    @contextmanager
    def _use_attempt(self, attempt):
        if attempt._authority is not self._authority:
            raise ValueError("Attempt belongs to a different coordinator")
        attempt._lock.acquire()
        try:
            yield
        finally:
            # A superseder either sees this lock available or leaves disposal to
            # the operation currently holding it.
            with self._condition:
                current = self._current(attempt)
                if current:
                    attempt._lock.release()
            if not current:
                try:
                    self._dispose_attempt(attempt)
                finally:
                    attempt._lock.release()

    def _check_attempt(self, attempt):
        with self._condition:
            if not self._current(attempt):
                raise AttemptSuperseded("Task or parent generation was superseded")
            if attempt._closed:
                raise ValueError("Expected an open attempt from this coordinator")

    @staticmethod
    def _lineage(attempt):
        while attempt is not None:
            yield attempt
            cut = attempt._parent
            attempt = cut.parent if cut is not None else None

    def _current(self, attempt):
        return all(member.task_id is None or self._tasks.get(member.task_id, 0) == member.task_generation
                   for member in self._lineage(attempt))

    def _parent_status(self, cut):
        if cut is None or cut._published is not None:
            return None
        while cut is not None:
            if cut._published is None and cut.parent._closed:
                return Status.CONFLICT
            cut = cut.parent._parent
        return Status.WAITING

    def _advance_task(self, task_id):
        self._tasks[task_id] = self._tasks.get(task_id, 0) + 1
        return tuple(attempt for attempt in self._active.values() if not self._current(attempt))

    def _discard_revoked(self, attempts):
        for attempt in attempts:
            if attempt._lock.acquire(blocking=False):
                try:
                    self._dispose_attempt(attempt)
                finally:
                    attempt._lock.release()

    def _dispose_attempt(self, attempt):
        attempt._closed = True
        try:
            attempt._scope.close()
        except Exception as exc:
            self.cleanup_errors.append(str(exc))

    def supersede(self, task_id):
        if not isinstance(task_id, str) or not task_id:
            raise ValueError("Expected a nonempty task ID")
        with self._condition:
            revoked = self._advance_task(task_id)
            generation = self._tasks[task_id]
        self._discard_revoked(revoked)
        return generation

    def seal(self, attempt):
        """Freeze a completed tool trace for speculative children."""
        with self._use_attempt(attempt):
            self._check_attempt(attempt)
            if attempt.task_id is None or attempt._sealed or attempt._responses is None:
                raise ValueError("Only a completed, unsealed task can seal a checkpoint")
            attempt._sealed = Cut(attempt)
            return attempt._sealed

    @staticmethod
    def _load_calls(recorded):
        return tuple(ToolCall(name, tuple(json.loads(args))) for name, args in recorded)

    def call(self, attempt, call):
        """Execute one tool call and return its private observation to the caller."""
        return self.run(attempt, (call,)).responses[0]

    def run(self, attempt, calls):
        """Execute a batch and append it to the attempt's ordered transcript."""
        with self._use_attempt(attempt):
            calls = tuple(calls)
            if self._has_barrier(attempt) or any(call.name == "external-barrier" for call in calls):
                raise ValueError("Use the barrier operation for a response-dependent external write")
            return self._run_locked(attempt, calls)

    @staticmethod
    def _has_barrier(attempt):
        return bool(attempt._calls and attempt._calls[-1][0] == "external-barrier")

    def _run_locked(self, attempt, calls):
        self._check_attempt(attempt)
        if attempt._sealed is not None:
            raise ValueError("A sealed attempt cannot execute more tools")
        recorded = tuple((call.name, response_json(call.args)) for call in calls)
        if not recorded:
            raise ValueError("Expected at least one tool call")
        try:
            execution = self.execute(attempt.draft, self._load_calls(recorded), None)
            if execution.rejection is not None:
                raise ToolRejected(execution.rejection)
            if execution.mismatch is not None or len(execution.responses) != len(recorded):
                raise RuntimeError("Incomplete original trace")
            responses = tuple(response_json(response) for response in execution.responses)
        except BaseException:
            # A partial batch may include changes absent from the transcript.
            attempt._closed = True
            raise
        self._check_attempt(attempt)
        attempt._calls += recorded
        attempt._responses = (attempt._responses or ()) + responses
        return execution

    @contextmanager
    def _publication_slot(self):
        ticket = object()
        with self._condition:
            if self._editing_head == get_ident():
                raise AuthorityBlocked("An exclusive edit cannot publish or close its own authority")
            self._queue.append(ticket)
        try:
            with self._condition:
                with effect_span("idle_wait", "publication_slot"):
                    self._condition.wait_for(lambda: self._queue[0] is ticket)
            yield
        finally:
            with self._condition:
                self._queue.remove(ticket)
                self._condition.notify_all()

    def _publish(self, attempt, expected_head, owner, scope, method, timings, *, select=False, replays=0,
                 effective_calls=None):
        intents = ()
        recorded = attempt._calls
        if self._merge_order.keeps_history and effective_calls is not None:
            recorded = tuple((call.name, response_json(call.args)) for call in effective_calls)
        if self._effects is not None:
            intents = self.execute.intents(self._load_calls(attempt._calls),
                                           tuple(json.loads(response) for response in attempt._responses))
            if self._effects.freeze is not None:
                try:
                    self._effects.check_publication()
                except AuthorityBlocked as exc:
                    return Publication(Status.BLOCKED, replays=replays, timings=timings, detail=str(exc))
                with ExitStack() as frozen_scope:
                    durable = frozen_scope.enter_context(self._effects.freeze(owner))
                    return self._swap_head(attempt, expected_head, durable, frozen_scope, method, timings,
                                           intents, recorded, select=select, replays=replays)
        return self._swap_head(attempt, expected_head, owner, scope, method, timings, intents,
                               recorded, select=select, replays=replays)

    @effect_timed("publication_swap")
    def _swap_head(self, attempt, expected_head, owner, scope, method, timings, intents, recorded, *, select, replays):
        started = perf_counter()
        with self._condition:
            if self._head is not expected_head:
                raise RuntimeError("The publication slot lost its checkpoint")
            if not self._current(attempt):
                return Publication(Status.SUPERSEDED, replays=replays, timings=timings)
            current = expected_head.generation
            generation = Generation(current.number + 1, owner)
            if self._effects is not None:
                try:
                    self._effects.publish(attempt._publication, current.number, current.owner, owner, intents)
                except PublicationIndeterminate as exc:
                    self._indeterminate_publication = attempt.publication
                    self._indeterminate_checkpoint = scope.pop_all()
                    attempt._closed = True
                    return Publication(Status.INDETERMINATE, replays=replays, timings=timings,
                                       publication=attempt.publication, detail=str(exc), committed=None)
                except AuthorityBlocked as exc:
                    return Publication(Status.BLOCKED, replays=replays, timings=timings, detail=str(exc))
            self._head = _Head(generation, scope.pop_all())
            if self._merge_order.keeps_history:
                self._history.append((generation.number, recorded))
            attempt._closed = True
            if attempt._sealed is not None:
                attempt._sealed._published = generation
            revoked = self._advance_task(attempt.task_id) if select else ()
        timings["promotion_s"] = perf_counter() - started
        self._discard_revoked(revoked)
        return Publication(Status.COMMITTED, replays=replays, timings=timings, method=method,
                           publication=attempt._publication, committed=True)

    def finish(self, attempt, *, replay=True):
        return self._finish(attempt, replay=replay, select=False)

    def select(self, winner, *, replay=True):
        """Publish the chosen alternative, validating replay if stale, then revoke its siblings."""
        return self._finish(winner, replay=replay, select=True)

    def _finish(self, attempt, *, replay, select):
        with self._use_attempt(attempt):
            if self._has_barrier(attempt):
                raise ValueError("Use the barrier operation to finish this attempt")
            result = self._finish_locked(attempt, replay=replay, select=select)
        return self._deliver(result)

    def barrier(self, attempt, endpoint, payload, *, replay=True):
        """Publish the validated prefix and return the brokered response."""
        if self._effects is None:
            raise PermissionError("External effects are disabled")
        call = ToolCall("external-barrier", (endpoint, payload))
        with self._use_attempt(attempt):
            if self._has_barrier(attempt):
                if attempt._calls[-1] != (call.name, response_json(call.args)):
                    raise ValueError("The open barrier must be retried with the same request")
            else:
                self._run_locked(attempt, (call,))
            result = self._finish_locked(attempt, replay=replay, select=False)
        return self._deliver(result)

    def effect_receipts(self, publication):
        if self._effects is None:
            raise PermissionError("External effects are disabled")
        return self._effects.receipts(publication)

    def effect_publication_status(self, publication):
        if self._effects is None:
            raise PermissionError("External effects are disabled")
        generation = self._effects.publication_generation(publication)
        return {"committed": generation is not None, "generation": generation}

    def drain_effects(self):
        if self._effects is None:
            raise PermissionError("External effects are disabled")
        with self._condition:
            self._require_resolved()
            if self._head is None:
                raise RuntimeError("The checkpoint authority is closed")
            generation = self._head.generation.number
        self._effects.drain(through_generation=generation)

    def _deliver(self, result):
        if self._effects is None or result.status != Status.COMMITTED:
            return result
        blocked = None
        try:
            self.drain_effects()
        except AuthorityBlocked as exc:
            blocked = str(exc)
        try:
            receipts = tuple(self.effect_receipts(result.publication))
        except AuthorityBlocked as exc:
            return replace(result, status=Status.INDETERMINATE, detail=str(exc))
        if blocked is not None:
            states = {receipt["state"] for receipt in receipts}
            if states & {"sending", "indeterminate"}:
                return replace(result, status=Status.INDETERMINATE, detail=blocked, effects=receipts)
            if "pending" in states:
                return replace(result, status=Status.BLOCKED, detail=blocked, effects=receipts)
        return replace(result, effects=receipts)

    def _finish_locked(self, attempt, *, replay, select):
        queued = perf_counter()
        with self._publication_slot():
            with self._condition:
                try:
                    self._require_resolved()
                except AuthorityBlocked as exc:
                    return Publication(Status.BLOCKED, detail=str(exc))
            with self._pin_head() as head:
                result = self._finish_on_head(attempt, head, replay, select, perf_counter() - queued)
            if result.status not in (Status.WAITING, Status.BLOCKED) and not (select and result.status == Status.CONFLICT):
                attempt._closed = True
            return result

    def _finish_on_head(self, attempt, head, replay, select, queue_seconds):
        with self._condition:
            if not self._current(attempt):
                return Publication(Status.SUPERSEDED)
            if attempt._closed:
                raise ValueError("Expected an open attempt from this coordinator")
            if select and (attempt.task_id is None or attempt._parent is not None or attempt._sealed is not None):
                raise ValueError("Selection requires an unsealed root task")
            if attempt._responses is None:
                raise ValueError("Run the trace before finishing the attempt")
            parent = attempt._parent
            parent_status = self._parent_status(parent)
            if parent_status == Status.WAITING:
                return Publication(Status.WAITING)
        timings = {"queue_s": queue_seconds}
        base = head.generation
        required = attempt.base if parent is None else parent._published
        exact_cut = parent is None or required is not None and required.owner is parent.parent.draft
        if required is base and exact_cut:
            method = "select" if select else "promotion"
            return self._publish(attempt, head, attempt.draft, attempt._scope, method, timings, select=select)
        if parent_status == Status.CONFLICT or (select and not replay) or (
            not select and attempt.merge_policy == "promotion"
        ):
            return self._conflict(base.owner, timings)
        calls = self._load_calls(attempt._calls)
        expected = tuple(json.loads(response) for response in attempt._responses)
        # A staged rule may use the donor's base. A speculative donor inherited
        # unpublished state, so a changed lineage has to validate by execution.
        policy = "replay" if select or parent is not None else attempt.merge_policy
        for name, stage, needs_base, needs_history in self._merge_order.candidates(policy, calls):
            if needs_base and attempt._base_snapshot is None:
                continue
            with ExitStack() as scope:
                started = perf_counter()
                try:
                    context = {}
                    if needs_base:
                        context["draft_base"] = attempt._base_snapshot
                    if needs_history:
                        context["history"] = tuple(self._load_calls(entry) for generation, entry in self._history
                                                   if generation > attempt.base.number)
                    candidate = scope.enter_context(stage(base.owner, attempt.draft, calls, expected, **context))
                except MergeConflict as conflict:
                    return self._conflict(base.owner, timings, mismatch=conflict.mismatch,
                                          detail=str(conflict), observation=conflict.observation)
                except AuthorityBlocked as blocked:
                    return Publication(Status.BLOCKED, timings=timings, detail=str(blocked))
                except PermissionError:
                    raise
                except Unsupported:
                    continue
                except Exception as exc:
                    # The rule has not handed off a candidate. Its private
                    # resources unwind before the next rule or replay starts.
                    logger.warning("Merge rule %s failed before publication (%s)", name, type(exc).__name__)
                    continue
                else:
                    effective_calls = None
                    if isinstance(candidate, StagedMerge):
                        effective_calls = candidate.calls
                        name = candidate.method or name
                        candidate = candidate.owner
                    if candidate is None or candidate is base.owner or candidate is attempt.draft:
                        raise RuntimeError("A merge strategy must yield an independently owned candidate")
                    timings["merge_stage_s"] = perf_counter() - started
                    return self._publish(attempt, head, candidate, scope, name, timings,
                                         effective_calls=effective_calls)
        if not replay:
            return self._conflict(base.owner, timings)
        with ExitStack() as scope:
            started = perf_counter()
            candidate = scope.enter_context(self.fork(base.owner))
            timings["replay_fork_s"] = perf_counter() - started
            started = perf_counter()
            try:
                with effect_span("validation", "replay_tools"):
                    execution = self.execute(candidate, calls, expected)
            except AuthorityBlocked as exc:
                return Publication(Status.BLOCKED, replays=1, timings=timings, detail=str(exc))
            timings.update(execution.timings, replay_wall_s=perf_counter() - started)
            started = perf_counter()
            mismatch = next((
                index for index, (original, response) in enumerate(zip(attempt._responses, execution.responses))
                if original != response_json(response)
            ), None)
            timings["authority_validation_s"] = perf_counter() - started
            if mismatch is not None:
                return self._conflict(base.owner, timings, mismatch=mismatch, replays=1)
            if execution.rejection is not None and execution.mismatch == len(execution.responses) < len(calls):
                return self._conflict(base.owner, timings, mismatch=execution.mismatch, replays=1,
                                      detail=f"Replay tool rejected the call: {execution.rejection}")
            if execution.mismatch is not None or execution.rejection is not None or len(execution.responses) != len(calls):
                raise RuntimeError("Incomplete replay trace")
            method = "select-replay" if select else "replay"
            return self._publish(attempt, head, candidate, scope, method, timings, select=select, replays=1)
