"""A local JSON-lines tool interface for callers that keep their own planning loop."""

from collections import deque
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import asdict
import json
from threading import Condition, Event, Lock, Thread

from tmerge.gateway import Status

from .replay import AttemptSuperseded, ToolCall, response_json


PUBLICATION_ACTIONS = ("finish", "select", "barrier")


class PublicationOutcomeUnknown(ConnectionError):
    """A sent publication request may have committed before its reply was lost."""

    def __init__(self, session, request_id):
        super().__init__(f"Publication outcome unknown for session {session!r}, request {request_id}")
        self.session = session
        self.request_id = request_id


class _SessionServer:
    def __init__(self, coordinator, sink, tools, publications):
        self.coordinator = coordinator
        self.sink = sink
        self.tools = tools
        self.publications = publications
        self.sessions = {}
        self.pending = {}
        self.condition = Condition()
        self.output_lock = Lock()
        self.output_failed = Event()
        self.output_error = None

    def emit(self, request, *, result=None, error=None):
        response = {"ok": True, "result": result} if error is None else {"ok": False, "error": str(error)}
        if isinstance(error, AttemptSuperseded):
            response["code"] = Status.SUPERSEDED.value
        identifier = request.get("request_id")
        if isinstance(identifier, str) and identifier:
            session = request.get("session")
            response.update(session=session if isinstance(session, str) else None, request_id=identifier)
        with self.output_lock:
            if self.output_error is None:
                try:
                    print(response_json(response), file=self.sink, flush=True)
                except OSError as exc:
                    self.output_error = exc
                    self.output_failed.set()

    def submit(self, request, done):
        session = session_id(request)
        with self.condition:
            queue = self.pending.setdefault(session, deque())
            if len(queue) >= 64:
                raise ValueError("Too many pending requests in this session")
            queue.append((request, done))
            if len(queue) == 1:
                self.schedule(session, queue)

    def schedule(self, session, queue):
        request, done = queue[0]
        executor = self.publications if request.get("action") in PUBLICATION_ACTIONS else self.tools
        executor.submit(self.run, session, request, done)

    def run(self, session, request, done):
        try:
            if self.output_failed.is_set():
                return
            try:
                result = dispatch(self.coordinator, self.sessions, request)
                self.emit(request, result=result)
            except Exception as exc:
                self.emit(request, error=exc)
        finally:
            with self.condition:
                queue = self.pending[session]
                queue.popleft()
                if queue:
                    self.schedule(session, queue)
                else:
                    del self.pending[session]
                    self.condition.notify_all()
            if done is not None:
                done.set()

    def drain(self):
        with self.condition:
            self.condition.wait_for(lambda: not self.pending)
        with ExitStack() as cleanup:
            for scope, _ in self.sessions.values():
                cleanup.callback(scope.close)
        if self.output_error is not None:
            raise self.output_error


def serve_sessions(coordinator, source, sink, *, workers=4):
    """Run tagged requests across sessions while preserving each session's order."""
    with (ThreadPoolExecutor(max_workers=workers) as tools,
          ThreadPoolExecutor(max_workers=1) as publications):
        server = _SessionServer(coordinator, sink, tools, publications)
        try:
            for line in source:
                if server.output_failed.is_set():
                    break
                request = {}
                try:
                    message = json.loads(line)
                    if not isinstance(message, dict):
                        raise ValueError("Expected a JSON request object")
                    request = message
                    if "request_id" in request:
                        identifier = request["request_id"]
                        if not isinstance(identifier, str) or not identifier:
                            raise ValueError("Expected a nonempty request ID")
                        server.submit(request, None)
                    else:
                        # Untagged callers expect one reply in input order.
                        done = Event()
                        server.submit(request, done)
                        done.wait()
                except Exception as exc:
                    server.emit(request, error=exc)
        finally:
            server.drain()


class ToolSessionClient:
    """Match responses on a shared pipe after the caller reads the ready message."""

    def __init__(self, source, sink):
        self.source, self.sink = source, sink
        self._state_lock = Lock()
        self._write_lock = Lock()
        self._pending = {}
        self._next_id = 0
        self._failure = None
        self._closed = False
        Thread(target=self._receive, name="tool-session-responses", daemon=True).start()

    def send(self, action, session, **payload):
        future = Future()
        with self._write_lock:
            with self._state_lock:
                if self._closed:
                    raise RuntimeError("The tool session client is closed")
                if self._failure is not None:
                    raise RuntimeError("The tool session connection failed") from self._failure
                self._next_id += 1
                identifier = str(self._next_id)
                self._pending[session, identifier] = (action, future)
            request = {**payload, "action": action, "session": session, "request_id": identifier}
            try:
                print(response_json(request), file=self.sink, flush=True)
            except (TypeError, ValueError):
                with self._state_lock:
                    self._pending.pop((session, identifier), None)
                raise
            except OSError as exc:
                self._fail(exc)
        return future.result()

    def call(self, session, tool, *args):
        return self.send("call", session, tool=tool, args=list(args))

    def close(self):
        """Close requests. The receiver can still drain replies until server EOF."""
        with self._write_lock:
            self._closed = True
            self.sink.close()

    def _receive(self):
        try:
            for line in self.source:
                reply = json.loads(line)
                key = (reply["session"], reply["request_id"])
                ok = reply["ok"]
                value = reply["result" if ok else "error"]
                with self._state_lock:
                    _, future = self._pending.pop(key)
                if ok:
                    future.set_result(value)
                elif reply.get("code") == Status.SUPERSEDED.value:
                    future.set_exception(AttemptSuperseded(value))
                else:
                    future.set_exception(RuntimeError(value))
        except Exception as exc:
            self._fail(exc)
        else:
            self._fail(EOFError("The tool session server closed its reply stream"))

    def _fail(self, exc):
        with self._state_lock:
            if self._failure is None:
                self._failure = exc
            pending, self._pending = self._pending, {}
        for (session, identifier), (action, future) in pending.items():
            if action in PUBLICATION_ACTIONS:
                unknown = PublicationOutcomeUnknown(session, identifier)
                unknown.__cause__ = exc
                future.set_exception(unknown)
            else:
                future.set_exception(exc)


def session_id(request):
    session = request["session"]
    if not isinstance(session, str) or not session:
        raise ValueError("Expected a nonempty session ID")
    return session


def dispatch(coordinator, sessions, request):
    action, session = request["action"], session_id(request)
    if action == "supersede":
        return {"task_generation": coordinator.supersede(request["task_id"])}
    if action == "effect-receipts":
        return coordinator.effect_receipts(request["publication"])
    if action == "publication-status":
        return coordinator.effect_publication_status(request["publication"])
    if action == "drain-effects":
        return coordinator.drain_effects()
    if action == "begin":
        if session in sessions:
            raise ValueError("Session is already open")
        parent_id = request.get("parent_session")
        parent = None
        if parent_id is not None:
            entry = sessions.get(parent_id) if isinstance(parent_id, str) else None
            if entry is None:
                raise ValueError("Expected an open parent session")
            parent = entry[1]._sealed
            if parent is None:
                raise ValueError("The parent session has no sealed checkpoint")
        with ExitStack() as scope:
            attempt = scope.enter_context(coordinator.begin(
                task_id=request.get("task_id"), task_generation=request.get("task_generation"),
                parent=parent, merge_policy=request.get("merge_policy", "auto"),
            ))
            sessions[session] = scope.pop_all(), attempt
        result = {"base_generation": attempt.base.number}
        if attempt.task_id is not None:
            result["task_generation"] = attempt.task_generation
        if attempt.publication is not None:
            result["publication"] = attempt.publication
        return result

    entry = sessions.get(session)
    if entry is None:
        raise ValueError(f"Unknown session: {session}")
    scope, attempt = entry
    if action == "seal":
        coordinator.seal(attempt)
        return None
    if action == "call":
        name, args = request["tool"], request.get("args", [])
        if not isinstance(name, str) or not isinstance(args, list):
            raise ValueError("Expected a tool name and a JSON argument list")
        return coordinator.call(attempt, ToolCall(name, tuple(args)))
    if action in PUBLICATION_ACTIONS:
        replay = request.get("replay", True)
        if not isinstance(replay, bool):
            raise ValueError("Expected a boolean replay setting")
        try:
            if action == "barrier":
                result = coordinator.barrier(attempt, request["endpoint"], request.get("payload"), replay=replay)
            else:
                publish = coordinator.finish if action == "finish" else coordinator.select
                result = publish(attempt, replay=replay)
            return asdict(result)
        finally:
            if attempt.closed:
                sessions.pop(session)
                try:
                    scope.close()
                except Exception as exc:
                    # A cleanup error must not conceal an already-published result.
                    coordinator.cleanup_errors.append(str(exc))
    if action == "discard":
        sessions.pop(session)
        scope.close()
        return None
    raise ValueError(f"Unknown session action: {action}")
