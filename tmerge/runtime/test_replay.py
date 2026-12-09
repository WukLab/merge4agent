"""Regression tests for checkpoint ownership and response-validated replay."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager, suppress
from dataclasses import dataclass
from io import StringIO
import json
import socket
from threading import Event
import unittest

from tmerge.gateway import AuthorityBlocked, PublicationIndeterminate, Status, Unsupported

from .merge_order import MergePhase, MergeRule
from .replay import AttemptSuperseded, Execution, ReplayCoordinator, ToolCall, ToolRejected, run_segmented_trace, run_trace
from .tool_sessions import PublicationOutcomeUnknown, ToolSessionClient, serve_sessions


@dataclass
class Workbook:
    cells: dict
    closed: bool = False


@contextmanager
def fork(owner):
    assert not owner.closed
    draft = Workbook(owner.cells.copy())
    try:
        yield draft
    finally:
        draft.closed = True


def execute(owner, calls, expected):
    assert not owner.closed

    def invoke(call):
        if call.name == "read":
            return owner.cells.get(call.args[0])
        key, value = call.args
        owner.cells[key] = value
        return {"written": key}

    return run_trace(calls, invoke, expected)


def write(key, value):
    return ToolCall("write", (key, value))


class ReplayTest(unittest.TestCase):
    def coordinator(self, executor=execute, *, fork_owner=fork, strategies=None, rules=()):
        coordinator = ReplayCoordinator(Workbook({"source": 5}), fork=fork_owner, execute=executor,
                                        observe=lambda owner: owner.cells.copy(), strategies=strategies,
                                        rules=rules)
        self.addCleanup(coordinator.close)
        return coordinator

    def test_batch_keeps_only_the_promoted_sibling_open(self):
        coordinator = self.coordinator()

        def batch(owner, scopes):
            return tuple(scope.enter_context(fork(owner)) for scope in scopes)

        with coordinator.begin_siblings(3, fork_siblings=batch) as (left, winner, right):
            self.assertIs(left.base, winner.base)
            self.assertIs(right.base, winner.base)
            coordinator.run(left, [write("discarded", 20)])
            coordinator.run(winner, [write("winner", 10)])
            self.assertEqual(coordinator.finish(winner).status, Status.COMMITTED)
            self.assertEqual(coordinator.finish(left).status, Status.CONFLICT)
        self.assertTrue(left.draft.closed)
        self.assertTrue(right.draft.closed)
        self.assertFalse(winner.draft.closed)
        with coordinator.read_head() as head:
            self.assertIs(head, winner.draft)
            self.assertEqual(head.cells, {"source": 5, "winner": 10})
        coordinator.close()
        self.assertTrue(winner.draft.closed)

    def test_inplace_edit_excludes_pins_and_restores_after_partial_write(self):
        authority = self.coordinator()
        with self.assertRaises(AuthorityBlocked), authority.edit_head(fork, fork, expected_generation=0):
            self.fail("Borrowed head was editable")
        with authority.begin() as first:
            authority.call(first, write("first", 10))
            authority.finish(first)
        with (authority.read_head(), self.assertRaises(AuthorityBlocked),
              authority.edit_head(fork, fork, expected_generation=1)):
            self.fail("Pinned head was editable")
        with (self.assertRaisesRegex(ValueError, "injected"),
              authority.edit_head(fork, fork, expected_generation=1) as current):
            self.assertIs(current, first.draft)
            current.cells["partial"] = 20
            with self.assertRaises(AuthorityBlocked), authority.read_head():
                self.fail("Reader accessed a partial write")
            raise ValueError("injected")
        with authority.read_head() as restored:
            self.assertIsNot(restored, first.draft)
            self.assertEqual(restored.cells, {"source": 5, "first": 10})
        self.assertTrue(first.draft.closed)
        with authority.edit_head(fork, fork, expected_generation=1) as current:
            self.assertIs(current, restored)
            current.cells["second"] = 30
            with self.assertRaises(AuthorityBlocked):
                authority.close()
        with authority.read_head() as published:
            self.assertIs(published, restored)
            self.assertEqual(published.cells["second"], 30)

    def test_prepared_rollback_rejects_an_advanced_generation_with_same_owner(self):
        authority = self.coordinator()
        with authority.begin() as first:
            authority.call(first, write("first", 10))
            authority.finish(first)
        with authority.edit_head(fork, fork, expected_generation=1) as current:
            current.cells["second"] = 20

        def stale_backup(_):
            self.fail("A stale rollback checkpoint was acquired")

        with (self.assertRaisesRegex(AuthorityBlocked, "rollback generation"),
              authority.edit_head(stale_backup, fork, expected_generation=1)):
            self.fail("A stale edit was allowed to run")
        with authority.read_head() as head:
            self.assertIs(head, first.draft)
            self.assertEqual(head.cells["second"], 20)

    def test_failed_rollback_blocks_reads_of_the_mutated_head(self):
        authority = self.coordinator()
        with authority.begin() as attempt:
            authority.call(attempt, write("first", 10))
            authority.finish(attempt)

        @contextmanager
        def unavailable(_):
            raise RuntimeError("storage error")
            yield

        with (self.assertRaises(PublicationIndeterminate) as edit,
              authority.edit_head(fork, unavailable, expected_generation=1) as current):
            current.cells["partial"] = 20
            raise ValueError("injected")
        self.assertIn("injected", edit.exception.__notes__[0])
        self.assertIn("storage error", str(edit.exception.__cause__))
        with self.assertRaises(AuthorityBlocked), authority.read_head():
            self.fail("Reader accessed a head with failed rollback")

    def test_stale_edit_generation_is_refused_before_backup(self):
        authority = self.coordinator()
        for name in ("first", "second"):
            with authority.begin() as attempt:
                authority.call(attempt, write(name, 10))
                authority.finish(attempt)

        def backup(_):
            self.fail("Backup ran for a stale generation")

        with self.assertRaises(AuthorityBlocked), authority.edit_head(backup, fork, expected_generation=1):
            self.fail("Stale caller acquired the second publication")

    def test_backup_failure_leaves_the_published_head_readable(self):
        authority = self.coordinator()
        with authority.begin() as attempt:
            authority.call(attempt, write("first", 10))
            authority.finish(attempt)

        @contextmanager
        def unavailable(_):
            raise OSError("backup failed")
            yield

        with (self.assertRaisesRegex(OSError, "backup failed"),
              authority.edit_head(unavailable, fork, expected_generation=1)):
            self.fail("An edit started without a backup")
        with authority.read_head() as head:
            self.assertIs(head, attempt.draft)

    def test_batch_replays_independent_calls_without_observing_a_conflict(self):
        replay_forks = []

        @contextmanager
        def replay_fork(owner):
            replay_forks.append(owner)
            with fork(owner) as child:
                yield child

        def batch(owner, scopes):
            return tuple(scope.enter_context(fork(owner)) for scope in scopes)

        with closing(ReplayCoordinator(
            Workbook({"source": 5}), fork=replay_fork, execute=execute, observe=None,
        )) as coordinator:
            with coordinator.begin_siblings(3, fork_siblings=batch, merge_policy="replay") as (a, b, c):
                coordinator.run(a, [write("source", 6)])
                coordinator.run(b, [write("independent", 10)])
                coordinator.run(c, [ToolCall("read", ("source",)), write("stale", 5)])
                self.assertEqual(coordinator.finish(a).method, "promotion")
                self.assertEqual(coordinator.finish(b).method, "replay")
                conflict = coordinator.finish(c)
                self.assertEqual((conflict.status, conflict.mismatch), (Status.CONFLICT, 0))
                self.assertIsNone(conflict.observation)
                self.assertEqual(len(replay_forks), 2)
            with coordinator.read_head() as head:
                self.assertEqual(head.cells, {"source": 6, "independent": 10})

    def test_batch_wrong_count_releases_prepared_forks(self):
        coordinator = self.coordinator()
        created = []

        def incomplete_batch(owner, scopes):
            created.append(scopes[0].enter_context(fork(owner)))
            return tuple(created)

        with self.assertRaisesRegex(ValueError, "wrong number"):
            with coordinator.begin_siblings(2, fork_siblings=incomplete_batch):
                self.fail("An incomplete batch must not expose attempts")
        self.assertTrue(created[0].closed)
        with coordinator.read_head() as head:
            self.assertEqual(head.cells, {"source": 5})

    def test_private_replay_preserves_both_independent_results(self):
        coordinator = self.coordinator()
        with coordinator.begin() as left, coordinator.begin() as right:
            coordinator.run(left, [write("left", 10)])
            coordinator.run(right, [ToolCall("read", ("source",)), write("right", 5)])
            with coordinator.read_head() as original:
                self.assertEqual(original.cells, {"source": 5})
            first = coordinator.finish(left)
            second = coordinator.finish(right)
            self.assertEqual((first.status, first.replays), (Status.COMMITTED, 0))
            self.assertEqual((second.status, second.replays), (Status.COMMITTED, 1))
            self.assertTrue(left.draft.closed)
            with self.assertRaises(ValueError):
                coordinator.finish(right)
        self.assertTrue(right.draft.closed)
        with coordinator.read_head() as final:
            self.assertEqual(final.cells, {"source": 5, "left": 10, "right": 5})
            self.assertFalse(final.closed)

    def test_changed_read_stops_replay_and_preserves_the_committed_state(self):
        replayed = []

        def executor(owner, calls, expected):
            if expected is not None:
                replayed.append(owner)
            return execute(owner, calls, expected)

        coordinator = self.coordinator(executor)
        with coordinator.begin() as writer, coordinator.begin() as dependent:
            coordinator.run(writer, [write("source", 6)])
            coordinator.run(dependent, [ToolCall("read", ("source",)), write("derived", 5)])
            coordinator.finish(writer)
            rejected = coordinator.finish(dependent)
            self.assertEqual((rejected.status, rejected.mismatch), (Status.CONFLICT, 0))
            self.assertEqual(rejected.observation, {"source": 6})
            self.assertEqual(replayed[0].cells, {"source": 6})
            self.assertTrue(replayed[0].closed)
            with coordinator.read_head() as head:
                self.assertIs(head, writer.draft)

    def test_replay_rejection_closes_the_attempt_at_the_rejected_call(self):
        def executor(owner, calls, expected):
            def invoke(call):
                if call.name == "read" and owner.cells.get("deleted"):
                    raise ToolRejected("Source disappeared")
                return execute(owner, (call,), None).responses[0]

            return run_segmented_trace(calls, expected, lambda call: call.name == "write", invoke,
                                       lambda batch, wanted: run_trace(batch, invoke, wanted))

        coordinator = self.coordinator(executor)
        with coordinator.begin() as writer, coordinator.begin() as stale:
            coordinator.run(writer, [write("deleted", True)])
            coordinator.run(stale, [write("private", 1), ToolCall("read", ("source",)), write("after", 2)])
            coordinator.finish(writer)
            outcome = coordinator.finish(stale)
            self.assertEqual((outcome.status, outcome.mismatch, outcome.replays), (Status.CONFLICT, 1, 1))
            self.assertIn("Source disappeared", outcome.detail)
            self.assertTrue(stale.closed)
            self.assertEqual(outcome.observation, {"source": 5, "deleted": True})

    def test_replay_transport_error_preserves_the_attempt_for_retry(self):
        failed = Event()

        def executor(owner, calls, expected):
            if expected is not None and not failed.is_set():
                failed.set()
                raise TimeoutError("Replay connection timed out")
            return execute(owner, calls, expected)

        coordinator = self.coordinator(executor)
        with coordinator.begin() as writer, coordinator.begin() as stale:
            coordinator.call(writer, write("first", 1))
            coordinator.call(stale, write("second", 2))
            coordinator.finish(writer)
            with self.assertRaises(TimeoutError):
                coordinator.finish(stale)
            self.assertFalse(stale.closed)
            self.assertEqual(coordinator.finish(stale).method, "replay")

    def test_authority_verifies_responses_even_if_executor_omits_mismatch(self):
        def executor(owner, calls, expected):
            return execute(owner, calls, None)

        coordinator = self.coordinator(executor)
        with coordinator.begin() as writer, coordinator.begin() as stale:
            coordinator.run(writer, [write("source", 6)])
            coordinator.run(stale, [ToolCall("read", ("source",)), write("derived", 5)])
            coordinator.finish(writer)
            rejected = coordinator.finish(stale)
        self.assertEqual(rejected.status, Status.CONFLICT)
        with coordinator.read_head() as head:
            self.assertEqual(head.cells, {"source": 6})

    def test_failed_conflict_observation_cannot_damage_the_head(self):
        coordinator = self.coordinator()

        def fail(owner):
            owner.cells["failed-probe"] = True
            raise TimeoutError("observation timed out")

        coordinator.observe = fail
        with coordinator.begin() as first, coordinator.begin() as stale:
            coordinator.run(first, [write("first", 1)])
            coordinator.run(stale, [write("stale", 1)])
            coordinator.finish(first)
            with self.assertLogs("tmerge.runtime.replay", "WARNING"):
                outcome = coordinator.finish(stale, replay=False)
            self.assertEqual(outcome.status, Status.CONFLICT)
            self.assertIsNone(outcome.observation)
            self.assertIn("Could not observe the current head (TimeoutError)", outcome.detail)
        with coordinator.begin() as following:
            self.assertEqual(following.draft.cells, {"source": 5, "first": 1})

    def test_replay_failure_keeps_the_live_head_and_disposes_candidate(self):
        failed = []

        def executor(owner, calls, expected):
            if expected is not None:
                owner.cells["partial"] = 1
                failed.append(owner)
                raise TimeoutError("private worker timed out")
            return execute(owner, calls, expected)

        coordinator = self.coordinator(executor)
        with coordinator.begin() as writer, coordinator.begin() as stale:
            coordinator.run(writer, [write("left", 10)])
            coordinator.run(stale, [write("right", 20)])
            coordinator.finish(writer)
            with self.assertRaises(TimeoutError):
                coordinator.finish(stale)
        self.assertTrue(failed[0].closed)
        with coordinator.read_head() as head:
            self.assertEqual(head.cells, {"source": 5, "left": 10})

    def test_a_response_from_an_earlier_tool_turn_fences_a_later_write(self):
        coordinator = self.coordinator()
        with coordinator.begin() as reader, coordinator.begin() as other:
            source = coordinator.call(reader, ToolCall("read", ("source",)))
            coordinator.call(other, write("source", 6))
            coordinator.finish(other)
            coordinator.call(reader, write("derived", source * 2))

            result = coordinator.finish(reader)
            self.assertEqual((result.status, result.mismatch), (Status.CONFLICT, 0))
            self.assertEqual(result.observation, {"source": 6})

    def test_incremental_replay_keeps_the_order_of_calls_across_turns(self):
        coordinator = self.coordinator()
        with coordinator.begin() as first, coordinator.begin() as second:
            coordinator.call(first, write("other", 10))
            coordinator.call(second, write("derived", 8))
            self.assertEqual(coordinator.call(second, ToolCall("read", ("derived",))), 8)
            coordinator.call(second, write("derived", 9))
            coordinator.finish(first)
            self.assertEqual(coordinator.finish(second).status, Status.COMMITTED)
        with coordinator.read_head() as head:
            self.assertEqual(head.cells, {"source": 5, "other": 10, "derived": 9})

    def test_failed_later_tool_call_prevents_publishing_earlier_success(self):
        def executor(owner, calls, expected):
            if calls[0].name == "fail":
                owner.cells["partial"] = 1
                raise TimeoutError("tool failed after mutating its fork")
            return execute(owner, calls, expected)

        coordinator = self.coordinator(executor)
        with coordinator.begin() as draft:
            coordinator.call(draft, write("ok", 1))
            with self.assertRaises(TimeoutError):
                coordinator.call(draft, ToolCall("fail"))
            with self.assertRaisesRegex(ValueError, "open attempt"):
                coordinator.finish(draft)
        self.assertTrue(draft.draft.closed)
        with coordinator.read_head() as head:
            self.assertEqual(head.cells, {"source": 5})

    def test_json_line_sessions_preserve_private_observations_and_conflict(self):
        coordinator = self.coordinator()
        requests = [
            {"action": "begin", "session": "reader"},
            {"action": "begin", "session": "writer"},
            {"action": "call", "session": "reader", "tool": "read", "args": ["source"]},
            {"action": "call", "session": "writer", "tool": "write", "args": ["source", 6]},
            {"action": "finish", "session": "writer"},
            {"action": "call", "session": "reader", "tool": "write", "args": ["derived", 5]},
            {"action": "finish", "session": "reader"},
        ]
        source = StringIO("".join(json.dumps(request) + "\n" for request in requests))
        sink = StringIO()
        serve_sessions(coordinator, source, sink)
        replies = [json.loads(line)["result"] for line in sink.getvalue().splitlines()]
        self.assertEqual(replies[2], 5)
        self.assertEqual(replies[4]["status"], Status.COMMITTED)
        self.assertEqual(replies[-1]["status"], Status.CONFLICT)
        self.assertEqual(replies[-1]["mismatch"], 0)
        self.assertEqual(replies[-1]["observation"], {"source": 6})

    def test_invalid_request_metadata_keeps_the_session_pipe_open(self):
        coordinator = self.coordinator()
        source = StringIO(
            '{"action":"begin","session":"broken","request_id":NaN}\n'
            '{"action":"begin","session":1e999,"request_id":"bad-session"}\n'
            '{"action":"begin","session":"working"}\n'
            '{"action":"call","session":"working","tool":"read","args":["source"]}\n'
        )
        sink = StringIO()
        serve_sessions(coordinator, source, sink)
        invalid_id, invalid_session, begin, read = map(json.loads, sink.getvalue().splitlines())
        self.assertFalse(invalid_id["ok"])
        self.assertFalse(invalid_session["ok"])
        self.assertEqual((invalid_session["request_id"], invalid_session["session"]), ("bad-session", None))
        self.assertTrue(begin["ok"])
        self.assertEqual(read["result"], 5)

    def test_broken_reply_pipe_discards_queued_publication(self):
        coordinator = self.coordinator()
        requests = [
            {"action": "begin"},
            {"action": "call", "tool": "write", "args": ["key", 9]},
            {"action": "finish"},
        ]

        class BrokenSink(StringIO):
            def write(self, text):
                if '"written"' in text:
                    raise BrokenPipeError("reply pipe disconnected")
                return super().write(text)

        source = StringIO("".join(json.dumps({"session": "x", "request_id": str(index), **request}) + "\n"
                                  for index, request in enumerate(requests)))
        with self.assertRaises(BrokenPipeError):
            serve_sessions(coordinator, source, BrokenSink())
        with coordinator.read_head() as head:
            self.assertEqual(head.cells, {"source": 5})

    def test_a_missing_publication_reply_is_reported_as_unknown(self):
        sent = Event()

        class RequestSink(StringIO):
            def flush(self):
                sent.set()

        class ReplySource:
            def __iter__(self):
                if not sent.wait(timeout=5):
                    raise TimeoutError("test did not send a request")
                return iter(())

        client = ToolSessionClient(ReplySource(), RequestSink())
        self.addCleanup(client.close)
        with self.assertRaises(PublicationOutcomeUnknown) as failure:
            client.send("finish", "attempt")
        self.assertEqual((failure.exception.session, failure.exception.request_id), ("attempt", "1"))

    def test_tagged_sessions_reply_out_of_order_and_keep_local_order(self):
        entered, release = Event(), Event()

        def executor(owner, calls, expected):
            if calls[0] == write("slow", 1):
                entered.set()
                if not release.wait(timeout=5):
                    raise TimeoutError("Test did not release the slow call")
            return execute(owner, calls, expected)

        coordinator = self.coordinator(executor)
        requests = [
            ("slow", "begin", {}),
            ("slow", "call", {"tool": "write", "args": ["slow", 1]}),
            ("slow", "call", {"tool": "read", "args": ["slow"]}),
            ("fast", "begin", {}),
            ("fast", "call", {"tool": "read", "args": ["source"]}),
        ]
        left, right = socket.socketpair()
        with left, right, left.makefile("r") as source, left.makefile("w") as sink:
            with right.makefile("rw") as client, ThreadPoolExecutor(max_workers=1) as pool:
                server = pool.submit(serve_sessions, coordinator, source, sink)
                try:
                    for index, (session, action, payload) in enumerate(requests):
                        print(json.dumps({"session": session, "action": action, "request_id": str(index),
                                          **payload}), file=client)
                    client.flush()
                    self.assertTrue(entered.wait(timeout=5))
                    right.settimeout(3)
                    observed = {}
                    while "4" not in observed:
                        reply = json.loads(client.readline())
                        observed[reply["request_id"]] = reply
                    self.assertEqual(observed["4"]["result"], 5)
                    self.assertFalse({"1", "2"} & observed.keys())
                    release.set()
                    right.shutdown(socket.SHUT_WR)
                    order = []
                    for _ in range(len(requests) - len(observed)):
                        reply = json.loads(client.readline())
                        order.append(reply["request_id"])
                        observed[reply["request_id"]] = reply
                    self.assertLess(order.index("1"), order.index("2"))
                    self.assertEqual(observed["2"]["result"], 1)
                    server.result(timeout=5)
                finally:
                    release.set()
                    with suppress(OSError):
                        right.shutdown(socket.SHUT_RDWR)

    def test_client_multiplexes_tools_while_a_publication_waits(self):
        entered, release = Event(), Event()

        def executor(owner, calls, expected):
            if expected is not None:
                entered.set()
                if not release.wait(timeout=5):
                    raise TimeoutError("Test did not release publication")
            return execute(owner, calls, expected)

        coordinator = self.coordinator(executor)
        left, right = socket.socketpair()
        with left, right, left.makefile("r") as source, left.makefile("w") as sink:
            with right.makefile("r") as replies, right.makefile("w") as requests:
                with ThreadPoolExecutor(max_workers=3) as pool:
                    server = pool.submit(serve_sessions, coordinator, source, sink, workers=1)
                    client = ToolSessionClient(replies, requests)
                    try:
                        for session in ("writer", "stale", "fast"):
                            client.send("begin", session)
                        client.call("writer", "write", "writer", 1)
                        client.call("stale", "write", "stale", 2)
                        client.send("finish", "writer")
                        finishing = pool.submit(client.send, "finish", "stale")
                        self.assertTrue(entered.wait(timeout=5))
                        quick = pool.submit(client.call, "fast", "read", "source")
                        self.assertEqual(quick.result(timeout=2), 5)
                        release.set()
                        self.assertEqual(finishing.result(timeout=5)["replays"], 1)
                    finally:
                        release.set()
                        client.close()
                        right.shutdown(socket.SHUT_WR)
                        server.result(timeout=5)
                        left.shutdown(socket.SHUT_WR)

    def test_reader_and_later_replay_see_only_published_state(self):
        executing, resume = Event(), Event()
        replay_bases = []

        def executor(owner, calls, expected):
            if expected is None:
                return execute(owner, calls, expected)
            replay_bases.append(owner.cells.copy())
            result = execute(owner, calls, expected)
            if calls[0].args[0] == "next":
                executing.set()
                if not resume.wait(timeout=5):
                    raise TimeoutError("Test did not release the replay")
            return result

        coordinator = self.coordinator(executor)
        with coordinator.begin() as first, coordinator.begin() as next_, coordinator.begin() as last:
            coordinator.run(first, [write("first", 1)])
            coordinator.run(next_, [write("next", 2)])
            coordinator.run(last, [write("last", 3)])
            coordinator.finish(first)
            with ThreadPoolExecutor(max_workers=2) as pool:
                publishing = pool.submit(coordinator.finish, next_)
                try:
                    self.assertTrue(executing.wait(timeout=5))
                    pending = pool.submit(coordinator.finish, last)
                    with coordinator.read_head() as head:
                        self.assertEqual(head.cells, {"source": 5, "first": 1})
                finally:
                    resume.set()
                self.assertEqual(publishing.result(timeout=5).status, Status.COMMITTED)
                self.assertEqual(pending.result(timeout=5).status, Status.COMMITTED)
        self.assertEqual(replay_bases, [{"source": 5, "first": 1}, {"source": 5, "first": 1, "next": 2}])

    def test_slow_fork_and_reader_keep_old_head_alive_during_publication(self):
        entered, resume = Event(), Event()

        @contextmanager
        def slow_fork(owner):
            if armed.is_set():
                entered.set()
                if not resume.wait(timeout=5):
                    raise TimeoutError("Test did not release the fork")
            with fork(owner) as draft:
                yield draft

        armed = Event()
        coordinator = self.coordinator(fork_owner=slow_fork)
        with coordinator.begin() as first:
            coordinator.run(first, [write("first", 1)])
            coordinator.finish(first)

        def fork_from_head():
            with coordinator.begin() as attempt:
                return attempt.base.number, attempt.draft.cells

        with coordinator.begin() as second, ThreadPoolExecutor(max_workers=2) as pool:
            coordinator.run(second, [write("second", 2)])
            armed.set()
            with coordinator.read_head() as old:
                pending = pool.submit(fork_from_head)
                try:
                    self.assertTrue(entered.wait(timeout=5))
                    result = pool.submit(coordinator.finish, second).result(timeout=2)
                    self.assertEqual(result.status, Status.COMMITTED)
                    with coordinator.read_head() as current:
                        self.assertIs(current, second.draft)
                    self.assertEqual(old.cells, {"source": 5, "first": 1})
                finally:
                    resume.set()
            self.assertEqual(pending.result(timeout=5), (1, {"source": 5, "first": 1}))
            self.assertTrue(old.closed)

    def test_close_rejects_new_pins_and_drains_an_existing_reader(self):
        coordinator = self.coordinator()
        with coordinator.begin() as attempt:
            coordinator.run(attempt, [write("first", 1)])
            coordinator.finish(attempt)
        with coordinator.read_head() as owner:
            coordinator.close()
            self.assertFalse(owner.closed)
            with self.assertRaisesRegex(RuntimeError, "closed"):
                with coordinator.read_head():
                    self.fail("A closed authority handed out a checkpoint")
        self.assertTrue(owner.closed)

    def test_select_promotes_only_the_winner_and_fences_the_loser(self):
        coordinator = self.coordinator()
        with coordinator.begin(task_id="choose") as left, coordinator.begin(task_id="choose") as right:
            coordinator.run(left, [write("alternative", 1)])
            coordinator.run(right, [write("alternative", 2)])
            self.assertEqual(coordinator.select(right).method, "select")
            self.assertTrue(left.draft.closed)
            self.assertEqual(coordinator.finish(left).status, Status.SUPERSEDED)
            with coordinator.read_head() as owner:
                self.assertEqual(owner.cells["alternative"], 2)
            with self.assertRaisesRegex(ValueError, "generation"):
                with coordinator.begin(task_id="choose", task_generation=0):
                    self.fail("The old group reopened")

    def test_select_rejects_a_winner_from_an_old_base(self):
        coordinator = self.coordinator()
        with (coordinator.begin(task_id="choose") as winner,
              coordinator.begin(task_id="choose") as loser,
              coordinator.begin() as other):
            coordinator.run(winner, [write("alternative", 1)])
            coordinator.run(loser, [write("alternative", 2)])
            coordinator.run(other, [write("other", 2)])
            coordinator.finish(other)
            result = coordinator.select(winner, replay=False)
            self.assertEqual((result.status, result.replays), (Status.CONFLICT, 0))
            self.assertEqual(result.observation, {"source": 5, "other": 2})
            self.assertFalse(winner.closed)
            self.assertEqual(coordinator.select(winner).method, "select-replay")
            self.assertEqual(coordinator.finish(loser).status, Status.SUPERSEDED)

    def test_bad_publication_request_does_not_discard_a_sealed_parent(self):
        coordinator = self.coordinator()
        requests = [
            {"session": "parent", "action": "begin", "task_id": "parent-task"},
            {"session": "parent", "action": "finish"},
            {"session": "parent", "action": "call", "tool": "write", "args": ["parent", 1]},
            {"session": "parent", "action": "seal"},
            {"session": "parent", "action": "select"},
            {"session": "parent", "action": "finish"},
            {"session": "parent", "action": "finish"},
        ]
        source = StringIO("".join(json.dumps(request) + "\n" for request in requests))
        sink = StringIO()
        serve_sessions(coordinator, source, sink)
        replies = list(map(json.loads, sink.getvalue().splitlines()))
        self.assertFalse(replies[1]["ok"])
        self.assertFalse(replies[4]["ok"])
        self.assertEqual(replies[5]["result"]["status"], Status.COMMITTED)
        self.assertEqual(replies[6]["error"], "Unknown session: parent")

    def test_superseded_tool_has_a_distinct_error(self):
        coordinator = self.coordinator()
        with coordinator.begin(task_id="obsolete") as attempt:
            coordinator.supersede("obsolete")
            with self.assertRaises(AttemptSuperseded):
                coordinator.call(attempt, ToolCall("read", ("source",)))

    def test_child_requires_parent_publication_and_replays_after_parent_replay(self):
        for outcome in ("promoted", "superseded", "replayed"):
            with self.subTest(outcome=outcome):
                coordinator = self.coordinator()
                with coordinator.begin(task_id="parent") as parent:
                    coordinator.run(parent, [write("parent", 1)])
                    cut = coordinator.seal(parent)
                    with coordinator.begin(task_id="child", parent=cut) as child:
                        self.assertEqual(coordinator.call(child, ToolCall("read", ("parent",))), 1)
                        coordinator.call(child, write("child", 2))
                        self.assertEqual(coordinator.finish(child).status, Status.WAITING)
                        if outcome == "superseded":
                            coordinator.supersede("parent")
                            self.assertTrue(parent.draft.closed and child.draft.closed)
                            self.assertEqual(coordinator.finish(parent).status, Status.SUPERSEDED)
                            self.assertEqual(coordinator.finish(child).status, Status.SUPERSEDED)
                        elif outcome == "replayed":
                            with coordinator.begin() as other:
                                coordinator.run(other, [write("other", 1)])
                                coordinator.finish(other)
                            self.assertEqual(coordinator.finish(parent).method, "replay")
                            self.assertEqual(coordinator.finish(child).method, "replay")
                        else:
                            self.assertEqual(coordinator.finish(parent).method, "promotion")
                            self.assertEqual(coordinator.finish(child).method, "promotion")
                    with coordinator.read_head() as owner:
                        self.assertEqual("child" in owner.cells, outcome != "superseded")

    def test_grandchild_validates_all_ancestors_and_observations(self):
        for outcome in ("replay", "superseded", "read changed"):
            with self.subTest(outcome=outcome):
                coordinator = self.coordinator()
                with coordinator.begin(task_id="parent") as parent:
                    coordinator.call(parent, write("parent", 1))
                    parent_cut = coordinator.seal(parent)
                    with coordinator.begin(task_id="child", parent=parent_cut) as child:
                        coordinator.call(child, ToolCall("read", ("source",)))
                        coordinator.call(child, write("child", 2))
                        child_cut = coordinator.seal(child)
                        with coordinator.begin(task_id="grandchild", parent=child_cut) as grandchild:
                            self.assertEqual(coordinator.call(grandchild, ToolCall("read", ("child",))), 2)
                            coordinator.call(grandchild, write("grandchild", 3))
                            self.assertEqual(coordinator.finish(grandchild).status, Status.WAITING)
                            if outcome == "superseded":
                                self.assertEqual(coordinator.supersede("parent"), 1)
                                self.assertTrue(grandchild.draft.closed)
                                self.assertEqual(coordinator.finish(grandchild).status, Status.SUPERSEDED)
                                continue
                            with coordinator.begin() as other:
                                coordinator.call(other, write("source" if outcome == "read changed" else "other", 6))
                                coordinator.finish(other)
                            self.assertEqual(coordinator.finish(parent).method, "replay")
                            child_result = coordinator.finish(child)
                            grandchild_result = coordinator.finish(grandchild)
                            if outcome == "read changed":
                                self.assertEqual(child_result.mismatch, 0)
                                self.assertEqual(grandchild_result.status, Status.CONFLICT)
                                self.assertEqual(grandchild_result.replays, 0)
                            else:
                                self.assertEqual(child_result.method, "replay")
                                self.assertEqual(grandchild_result.method, "replay")
                                with coordinator.read_head() as owner:
                                    self.assertEqual(owner.cells["grandchild"], 3)

    def test_tool_sessions_keep_waiting_child_open_and_honor_supersession(self):
        coordinator = self.coordinator()
        requests = [
            {"session": "parent", "action": "begin", "task_id": "parent-task", "task_generation": 0},
            {"session": "parent", "action": "call", "tool": "write", "args": ["parent", 1]},
            {"session": "parent", "action": "seal"},
            {"session": "child", "action": "begin", "task_id": "child-task", "parent_session": "parent"},
            {"session": "child", "action": "call", "tool": "read", "args": ["parent"]},
            {"session": "child", "action": "finish"},
            {"session": "planner", "action": "supersede", "task_id": "parent-task"},
            {"session": "parent", "action": "finish"},
            {"session": "child", "action": "finish"},
        ]
        source = StringIO("".join(json.dumps(request) + "\n" for request in requests))
        sink = StringIO()
        serve_sessions(coordinator, source, sink)
        replies = [json.loads(line)["result"] for line in sink.getvalue().splitlines()]
        self.assertEqual(replies[4], 1)
        self.assertEqual(replies[5]["status"], Status.WAITING)
        self.assertEqual(replies[6]["task_generation"], 1)
        self.assertEqual([reply["status"] for reply in replies[7:]], [Status.SUPERSEDED, Status.SUPERSEDED])

    def test_supersede_during_replay_is_checked_at_publication(self):
        ready, resume = Event(), Event()

        def executor(owner, calls, expected):
            if expected is not None:
                ready.set()
                if not resume.wait(timeout=5):
                    raise TimeoutError("Test did not release the replay")
            return execute(owner, calls, expected)

        coordinator = self.coordinator(executor)
        with coordinator.begin(task_id="stale") as stale, coordinator.begin() as other:
            coordinator.run(stale, [write("revoked", 1)])
            coordinator.run(other, [write("other", 2)])
            coordinator.finish(other)
            with ThreadPoolExecutor(max_workers=1) as pool:
                pending = pool.submit(coordinator.finish, stale)
                try:
                    self.assertTrue(ready.wait(timeout=5))
                    coordinator.supersede("stale")
                finally:
                    resume.set()
                self.assertEqual(pending.result(timeout=5).status, Status.SUPERSEDED)
            self.assertTrue(stale.draft.closed)
            with coordinator.read_head() as owner:
                self.assertEqual(owner.cells, {"source": 5, "other": 2})

    def test_strategy_stages_or_declines_before_validated_replay(self):
        @contextmanager
        def stage(head, donor, calls, responses):
            if calls[0].args[0] != "eligible":
                raise Unsupported("Trace is not covered")
            with fork(head) as candidate:
                candidate.cells["eligible"] = donor.cells["eligible"]
                yield candidate

        coordinator = self.coordinator(strategies={"staged": stage})
        with (coordinator.begin() as first,
              coordinator.begin(merge_policy="staged") as eligible,
              coordinator.begin(merge_policy="staged") as fallback):
            coordinator.call(first, write("first", 1))
            coordinator.call(eligible, write("eligible", 2))
            coordinator.call(fallback, write("fallback", 3))
            coordinator.finish(first)
            self.assertEqual(coordinator.finish(eligible).method, "staged")
            self.assertEqual(coordinator.finish(fallback).method, "replay")
        with coordinator.read_head() as owner:
            self.assertEqual(owner.cells, {"source": 5, "first": 1, "eligible": 2, "fallback": 3})

    def test_base_observation_is_reused_without_changing_the_attempt(self):
        captured = []

        def capture(owner):
            captured.append(owner)
            snapshot = dict(owner.cells)
            owner.cells["export-cache"] = True
            return snapshot

        @contextmanager
        def stage(head, donor, calls, responses, *, draft_base):
            self.assertEqual(draft_base, {"source": 5})
            with fork(head) as candidate:
                candidate.cells["second"] = donor.cells["second"]
                yield candidate

        def sibling_forks(owner, scopes):
            return tuple(scope.enter_context(fork(owner)) for scope in scopes)

        for use_batch in (False, True):
            with self.subTest(use_batch=use_batch), closing(ReplayCoordinator(
                Workbook({"source": 5}), fork=fork, execute=execute,
                observe=lambda owner: owner.cells.copy(), capture_base=capture,
                rules=(MergeRule("typed", MergePhase.OBJECT, frozenset({"write"}), stage, base_snapshot=True),),
            )) as coordinator:
                captured.clear()
                with ExitStack() as attempts:
                    if use_batch:
                        first, second = attempts.enter_context(
                            coordinator.begin_siblings(2, fork_siblings=sibling_forks, merge_policy="auto")
                        )
                    else:
                        first, second = (attempts.enter_context(coordinator.begin()) for _ in range(2))
                    coordinator.call(first, write("first", 1))
                    coordinator.call(second, write("second", 2))
                    self.assertEqual(coordinator.finish(first).method, "promotion")
                    self.assertEqual(coordinator.finish(second).method, "typed")
                    self.assertEqual(len(captured), 1)
                    self.assertTrue(captured[0].closed)
                with coordinator.read_head() as owner:
                    self.assertEqual(owner.cells, {"source": 5, "first": 1, "second": 2})

    def test_failed_base_observation_disables_only_the_staged_rule(self):
        captured = []

        @contextmanager
        def capture_view(owner):
            with fork(owner) as view:
                captured.append(view)
                yield view.cells

        def capture(cells):
            cells["incomplete-export"] = True
            raise TimeoutError("observation timed out")

        def stage(*args, **kwargs):
            self.fail("Staged merge used a failed base observation")

        with closing(ReplayCoordinator(
            Workbook({"source": 5}), fork=fork, execute=execute, observe=lambda owner: owner.cells.copy(),
            capture_base=capture, fork_for_capture=capture_view,
            rules=(MergeRule("typed", MergePhase.OBJECT, frozenset({"write"}), stage, base_snapshot=True),),
        )) as coordinator:
            with self.assertLogs("tmerge.runtime.replay", "WARNING") as log:
                with coordinator.begin() as first, coordinator.begin() as stale:
                    coordinator.call(first, write("first", 1))
                    coordinator.call(stale, write("stale", 2))
                    self.assertEqual(coordinator.finish(first).method, "promotion")
                    self.assertEqual(coordinator.finish(stale).method, "replay")
            self.assertEqual(len(log.records), 1)
            self.assertIn("Base observation failed at generation 0 (TimeoutError)", log.output[0])
            self.assertEqual(len(captured), 1)
            self.assertTrue(captured[0].closed)
            with coordinator.read_head() as owner:
                self.assertEqual(owner.cells, {"source": 5, "first": 1, "stale": 2})

    def test_transient_staging_error_unwinds_the_candidate_before_replay(self):
        private = []

        @contextmanager
        def stage(head, donor, calls, responses):
            with fork(head) as candidate:
                private.append(candidate)
                if donor.cells.get("second"):
                    candidate.cells["unpublished"] = 1
                    raise TimeoutError("private stage timed out")
                yield candidate

        coordinator = self.coordinator(strategies={"stage": stage})
        with coordinator.begin() as first, coordinator.begin(merge_policy="stage") as second:
            coordinator.call(first, write("first", 1))
            coordinator.call(second, write("second", 2))
            coordinator.finish(first)
            with self.assertLogs("tmerge.runtime.replay", "WARNING") as log:
                self.assertEqual(coordinator.finish(second).method, "replay")
            self.assertIn("Merge rule stage failed before publication (TimeoutError)", log.output[0])
            self.assertTrue(private[0].closed)
            with coordinator.read_head() as head:
                self.assertEqual(head.cells, {"source": 5, "first": 1, "second": 2})

    def test_automatic_order_skips_partial_rules_and_replays_only_after_all_decline(self):
        visited = []

        def rule(name, phase, tools):
            @contextmanager
            def stage(head, donor, calls, responses):
                with fork(head) as candidate:
                    visited.append((name, candidate))
                    if calls[0].name == "read":
                        raise Unsupported("Trace not eligible after inspection")
                    yield candidate

            return MergeRule(name, phase, frozenset(tools), stage)

        coordinator = self.coordinator(rules=(
            rule("objects", MergePhase.OBJECT, {"read", "write"}),
            rule("files", MergePhase.FILE, {"read", "write"}),
            rule("partial", MergePhase.PROCESS, {"write"}),
            rule("joint", MergePhase.PROCESS_AND_FILES, {"read", "write"}),
            rule("process", MergePhase.PROCESS, {"read", "write"}),
        ))
        with coordinator.begin() as first, coordinator.begin() as second:
            coordinator.call(first, write("first", 1))
            coordinator.run(second, (ToolCall("read", ("source",)), write("second", 2)))
            self.assertEqual(coordinator.finish(first).method, "promotion")
            self.assertEqual(visited, [])
            result = coordinator.finish(second)
            self.assertEqual((result.method, result.replays), ("replay", 1))
            self.assertEqual([name for name, _ in visited], ["joint", "process", "files", "objects"])
            self.assertTrue(all(candidate.closed for _, candidate in visited))

    def test_explicit_replay_bypasses_automatic_rules(self):
        def unexpected(*args):
            self.fail("Explicit replay called a staging rule")

        rule = MergeRule("files", MergePhase.FILE, frozenset({"write"}), unexpected)
        coordinator = self.coordinator(rules=(rule,))
        with coordinator.begin() as first, coordinator.begin(merge_policy="replay") as second:
            coordinator.call(first, write("first", 1))
            coordinator.call(second, write("second", 2))
            coordinator.finish(first)
            self.assertEqual(coordinator.finish(second).method, "replay")


class TraceTest(unittest.TestCase):
    def test_distinguishes_json_booleans_from_integers(self):
        result = run_trace([ToolCall("read")], lambda call: True, expected=(1,))
        self.assertIsInstance(result, Execution)
        self.assertEqual(result.mismatch, 0)
