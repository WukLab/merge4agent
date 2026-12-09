"""Verify default-deny routing, traced reads and deferred delivery."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from threading import Event, current_thread
import unittest
from unittest.mock import patch
from urllib.error import URLError
from uuid import uuid4

from tmerge.gateway import AuthorityBlocked, Status

from .effect_broker import EffectAuthority, EffectBroker, EffectExecutor, Endpoint
from .effect_journal import EffectJournal, PublicationChanged
from .replay import ReplayCoordinator, ToolCall, run_trace
from .tool_sessions import dispatch


READ = ToolCall("external-read", ("lookup",))
DEFER = ToolCall("external-defer", ("notify", {"ready": True}))


class EffectBrokerTest(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(TemporaryDirectory())
        self.journal = EffectJournal(Path(directory) / "effects.sqlite")
        self.origin = self.journal.initialize("app", "original")
        self.broker = EffectBroker({
            "lookup": Endpoint("read", "GET", "https://example.com/lookup"),
            "notify": Endpoint("outbox", "POST", "https://example.com/notify"),
        })
        self.executor = EffectExecutor(self.broker, self.execute)

    @staticmethod
    def execute(owner, calls, expected):
        return run_trace(calls, lambda call: owner.setdefault(call.name, call.args[0]), expected)

    def test_deferred_write_only_sends_after_publication(self):
        with patch.object(self.broker, "_exchange", return_value={"status": 202}) as exchange:
            draft = self.executor({}, (DEFER,))
            exchange.assert_not_called()
            self.assertTrue(draft.responses[0]["queued"])
            self.journal.publish("app", "winner", self.origin, "selected",
                                 self.executor.intents((DEFER,), draft.responses))
            self.broker.drain(self.journal, "app")
            self.broker.drain(self.journal, "app")
            exchange.assert_called_once()
            self.assertEqual(exchange.call_args.args[2], self.journal.receipts("app", "winner")[0]["key"])

    def test_replay_detects_changed_external_read_and_never_sends_the_write(self):
        calls = (ToolCall("local-before", (1,)), READ, DEFER, ToolCall("local-after", (2,)))
        with patch.object(self.broker, "_exchange", side_effect=[{"status": 200, "etag": "old"},
                                                                 {"status": 200, "etag": "new"}]) as exchange:
            draft = self.executor({}, calls)
            replay = {}
            checked = self.executor(replay, calls, draft.responses)
            self.assertEqual(checked.mismatch, 1)
            self.assertEqual(replay, {"local-before": 1})
            self.assertEqual(exchange.call_count, 2)

    def test_unknown_response_blocks_and_never_resends(self):
        calls = (DEFER,)
        draft = self.executor({}, calls)
        self.journal.publish("app", "winner", self.origin, "selected",
                             self.executor.intents(calls, draft.responses))
        with patch.object(self.broker, "_exchange", return_value={"status": 503}) as exchange:
            for _ in range(2):
                with self.assertRaises(AuthorityBlocked):
                    self.broker.drain(self.journal, "app")
            exchange.assert_called_once()
        self.assertEqual(self.journal.receipts("app", "winner")[0]["state"], "indeterminate")

    def test_refused_connection_leaves_delivery_pending_and_retryable(self):
        draft = self.executor({}, (DEFER,))
        self.journal.publish("app", "winner", self.origin, "selected",
                             self.executor.intents((DEFER,), draft.responses))
        with (patch.object(self.broker.opener, "open", side_effect=URLError(ConnectionRefusedError())),
              self.assertRaisesRegex(AuthorityBlocked, "Pending delivery")):
            self.broker.drain(self.journal, "app")
        self.assertEqual(self.journal.receipts("app", "winner")[0]["state"], "pending")
        with patch.object(self.broker, "_exchange", return_value={"status": 202}) as exchange:
            self.broker.drain(self.journal, "app")
            self.broker.drain(self.journal, "app")
        exchange.assert_called_once()
        self.assertEqual(self.journal.receipts("app", "winner")[0]["state"], "delivered")

    def test_policy_denies_unknown_or_reclassified_endpoints(self):
        with self.assertRaises(PermissionError):
            self.executor({}, (ToolCall("external-read", ("unknown",)),))
        with self.assertRaises(PermissionError):
            self.executor({}, (ToolCall("external-read", ("notify",)),))
        draft = self.executor({}, (DEFER,))
        self.broker.endpoints["notify"] = Endpoint("outbox", "POST", "https://example.com/new")
        with self.assertRaises(PermissionError):
            self.executor.intents((DEFER,), draft.responses)


class DurablePublicationTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.journal = EffectJournal(self.root / "effects.sqlite")
        self.broker = EffectBroker({
            "notify": Endpoint("outbox", "POST", "https://example.com/notify"),
            "create": Endpoint("barrier", "POST", "https://example.com/create"),
            "lookup": Endpoint("read", "GET", "https://example.com/lookup"),
        })
        self.effects = EffectAuthority(self.journal, "workspace", self.broker, lambda owner: str(owner))
        self.start = self.new_checkpoint({"source": 1})

    def new_checkpoint(self, data):
        path = self.root / uuid4().hex
        path.write_text(json.dumps(data))
        return path

    @contextmanager
    def fork(self, owner):
        yield self.new_checkpoint(self.observe(owner))

    @staticmethod
    def observe(owner):
        return json.loads(owner.read_text())

    def execute(self, owner, calls, expected):
        data = self.observe(owner)

        def invoke(call):
            if call.name == "read":
                return data[call.args[0]]
            key, value = call.args
            data[key] = value
            return True

        result = run_trace(calls, invoke, expected)
        owner.write_text(json.dumps(data))
        return result

    def coordinator(self, owner):
        return closing(ReplayCoordinator(
            owner, fork=self.fork, execute=self.execute, observe=self.observe, effects=self.effects,
        ))

    def test_status_only_conflict_keeps_validation_and_discards_the_intent(self):
        with (closing(ReplayCoordinator(self.start, fork=self.fork, execute=self.execute,
                                        observe=None, effects=self.effects)) as coordinator,
              coordinator.begin() as first, coordinator.begin() as stale,
              patch.object(self.broker, "_exchange", return_value={"status": 200}) as send):
            coordinator.call(stale, ToolCall("read", ("source",)))
            coordinator.call(stale, DEFER)
            coordinator.call(first, ToolCall("write", ("source", 2)))
            self.assertEqual(coordinator.finish(first).status, Status.COMMITTED)
            rejected = coordinator.finish(stale)
            self.assertEqual((rejected.status, rejected.mismatch, rejected.observation),
                             (Status.CONFLICT, 0, None))
            send.assert_not_called()
            with coordinator.begin() as redo:
                self.assertEqual(coordinator.call(redo, ToolCall("read", ("source",))), 2)
                coordinator.call(redo, DEFER)
                self.assertEqual(coordinator.finish(redo).status, Status.COMMITTED)
            send.assert_called_once()

    def test_ambiguous_journal_commit_is_adopted_and_dispatched_once(self):
        publish = self.journal.publish

        def lose_acknowledgment(*args):
            publish(*args)
            raise sqlite3.OperationalError("write acknowledgment lost")

        with patch.object(self.broker, "_exchange", return_value={"status": 200}) as exchange:
            with self.coordinator(self.start) as coordinator, coordinator.begin() as attempt:
                coordinator.call(attempt, DEFER)
                with patch.object(self.journal, "publish", side_effect=lose_acknowledgment):
                    result = coordinator.finish(attempt)
                self.assertEqual((result.status, result.publication), (Status.COMMITTED, attempt.publication))
                self.assertTrue(attempt.closed)
                with coordinator.read_head() as head:
                    self.assertEqual(str(head), self.journal.head("workspace").checkpoint)
            with self.coordinator(Path(self.journal.head("workspace").checkpoint)) as reopened:
                self.assertEqual(reopened.effect_publication_status(result.publication),
                                 {"committed": True, "generation": 1})
                reopened.drain_effects()
            exchange.assert_called_once()

    def test_commit_that_cannot_be_synced_fences_until_reopening(self):
        publish = self.journal.publish

        def lose_acknowledgment(*args):
            publish(*args)
            raise OSError("write acknowledgment lost")

        with patch.object(self.broker, "_exchange", return_value={"status": 200}) as exchange:
            with (self.coordinator(self.start) as coordinator, coordinator.begin() as attempt,
                  coordinator.begin() as later):
                coordinator.call(attempt, DEFER)
                coordinator.call(later, ToolCall("write", ("later", True)))
                with (patch.object(self.journal, "publish", side_effect=lose_acknowledgment),
                      patch.object(self.journal, "_sync_confirmed_commit", side_effect=OSError("sync failed"))):
                    result = coordinator.finish(attempt)
                self.assertEqual((result.status, result.publication), (Status.INDETERMINATE, attempt.publication))
                self.assertIsNone(result.committed)
                self.assertEqual(coordinator.finish(later).status, Status.BLOCKED)
                with self.assertRaises(AuthorityBlocked):
                    coordinator.drain_effects()
                exchange.assert_not_called()
            with self.coordinator(Path(self.journal.head("workspace").checkpoint)) as reopened:
                self.assertTrue(reopened.effect_publication_status(result.publication)["committed"])
                reopened.drain_effects()
                reopened.drain_effects()
            exchange.assert_called_once()

    def test_unexpected_journal_head_fences_reads_and_publication(self):
        with (self.coordinator(self.start) as coordinator, coordinator.begin() as attempt,
              coordinator.begin() as later):
            coordinator.call(attempt, ToolCall("write", ("first", True)))
            coordinator.call(later, ToolCall("write", ("later", True)))
            with patch.object(self.journal, "publish", side_effect=PublicationChanged):
                result = coordinator.finish(attempt)
            self.assertEqual(result.status, Status.INDETERMINATE)
            self.assertIsNone(result.committed)
            self.assertEqual(coordinator.finish(later).status, Status.BLOCKED)
            with self.assertRaises(AuthorityBlocked), coordinator.read_head():
                self.fail("Exposed a stale checkpoint after the journal changed")

    def test_pending_barrier_can_be_drained_without_restarting(self):
        with (self.coordinator(self.start) as coordinator, coordinator.begin() as attempt,
              patch.object(self.broker, "_exchange", return_value={"status": 201}) as exchange):
            with patch.object(self.broker, "_lease", side_effect=OSError("lease unavailable")):
                result = coordinator.barrier(attempt, "create", {"record": "one"})
            self.assertEqual(result.status, Status.BLOCKED)
            self.assertIs(result.committed, True)
            self.assertEqual(result.effects[0]["state"], "pending")
            self.assertTrue(attempt.closed)
            exchange.assert_not_called()
            status = dispatch(coordinator, {}, {"action": "publication-status", "session": "control",
                                               "publication": result.publication})
            self.assertEqual(status, {"committed": True, "generation": 1})
            dispatch(coordinator, {}, {"action": "drain-effects", "session": "control"})
            self.assertEqual(coordinator.effect_receipts(result.publication)[0]["state"], "delivered")
            with coordinator.begin() as following:
                coordinator.call(following, ToolCall("write", ("after", True)))
                self.assertEqual(coordinator.finish(following).status, Status.COMMITTED)
            exchange.assert_called_once()

    def test_replay_read_outage_does_not_close_the_attempt(self):
        healthy = {"status": 200, "etag": "unchanged"}
        with (self.coordinator(self.start) as coordinator, coordinator.begin() as first,
              coordinator.begin() as later, patch.object(self.broker, "_exchange", side_effect=(
                  healthy, {"status": 503}, healthy,
              ))):
            coordinator.call(first, ToolCall("write", ("first", True)))
            coordinator.call(later, READ)
            coordinator.finish(first)
            self.assertEqual(coordinator.finish(later).status, Status.BLOCKED)
            self.assertFalse(later.closed)
            self.assertEqual(coordinator.finish(later).method, "replay")

    def test_only_the_selected_fork_enqueues_and_reopens_from_the_durable_head(self):
        with self.coordinator(self.start) as coordinator:
            with (coordinator.begin(task_id="winner") as winner, coordinator.begin(task_id="winner") as loser,
                  coordinator.begin() as other):
                coordinator.call(loser, ToolCall("external-defer", ("notify", {"loser": True})))
                coordinator.call(winner, ToolCall("write", ("winner", True)))
                coordinator.call(winner, DEFER)
                coordinator.call(other, ToolCall("write", ("other", True)))
                coordinator.finish(other)
                with patch.object(self.broker, "_exchange", return_value={"status": 200}) as exchange:
                    result = coordinator.select(winner)
                    self.assertEqual((result.method, result.replays), ("select-replay", 1))
                    self.assertEqual(exchange.call_count, 1)
                    self.assertEqual(json.loads(exchange.call_args.args[1]), {"ready": True})
                self.assertEqual(coordinator.finish(loser).status, Status.SUPERSEDED)
        current = self.journal.head("workspace")
        with self.coordinator(Path(current.checkpoint)) as coordinator, coordinator.read_head() as head:
            self.assertEqual(self.observe(head), {"source": 1, "other": True, "winner": True})
            self.assertEqual(coordinator.effect_receipts(result.publication)[0]["state"], "delivered")

    def test_barrier_reports_remote_response_after_prefix_and_fences_uncertainty(self):
        with self.coordinator(self.start) as coordinator, coordinator.begin() as attempt:
            coordinator.call(attempt, ToolCall("write", ("prefix", True)))

            def exchange(endpoint, payload, key):
                self.assertTrue(self.observe(Path(self.journal.head("workspace").checkpoint))["prefix"])
                return {"status": 201, "id": 42}

            with patch.object(self.broker, "_exchange", side_effect=exchange):
                result = coordinator.barrier(attempt, "create", {"record": "one"})
            self.assertEqual((result.status, result.effects[0]["receipt"]["id"]), (Status.COMMITTED, 42))

            with coordinator.begin() as uncertain:
                with patch.object(self.broker, "_exchange", side_effect=TimeoutError("reply was lost")):
                    blocked = coordinator.barrier(uncertain, "create", {"record": "two"})
                self.assertEqual(blocked.status, Status.INDETERMINATE)
            with coordinator.begin() as later:
                coordinator.call(later, ToolCall("write", ("later", True)))
                with patch.object(self.effects, "freeze", side_effect=AssertionError("Fenced before freezing")) as freeze:
                    self.assertEqual(coordinator.finish(later).status, Status.BLOCKED)
                    freeze.assert_not_called()
                self.assertFalse(later.closed)
                self.journal.reconcile("workspace", blocked.effects[0]["key"], delivered=False, receipt=None)
                self.assertEqual(coordinator.finish(later).status, Status.COMMITTED)

    def test_a_later_unknown_delivery_does_not_change_an_earlier_receipt(self):
        first_published, finish_first = Event(), Event()
        main = current_thread()
        drain = self.effects.drain

        def drain_in_order(**kwargs):
            if current_thread() is not main:
                first_published.set()
                if not finish_first.wait(3):
                    raise TimeoutError("The second publication did not settle")
            drain(**kwargs)

        with (self.coordinator(self.start) as coordinator, coordinator.begin() as first,
              coordinator.begin() as second, ThreadPoolExecutor(max_workers=1) as pool):
            coordinator.call(first, DEFER)
            coordinator.call(second, DEFER)
            with (patch.object(self.effects, "drain", side_effect=drain_in_order),
                  patch.object(self.broker, "_exchange", side_effect=[{"status": 200}, {"status": 503}])):
                pending = pool.submit(coordinator.finish, first)
                try:
                    self.assertTrue(first_published.wait(3))
                    later = coordinator.finish(second)
                    self.assertEqual(later.status, Status.INDETERMINATE)
                finally:
                    finish_first.set()
                earlier = pending.result(3)
            self.assertEqual(earlier.status, Status.COMMITTED)
            self.assertEqual(earlier.effects[0]["state"], "delivered")

    def test_publication_rechecks_the_fence_after_preparing_its_checkpoint(self):
        with self.coordinator(self.start) as coordinator:
            with coordinator.begin() as deferred:
                coordinator.call(deferred, DEFER)
                with patch.object(self.effects, "drain"):
                    result = coordinator.finish(deferred)
                self.assertEqual(result.effects[0]["state"], "pending")

            @contextmanager
            def freeze(owner):
                self.assertIsNotNone(self.journal.claim_next("workspace"))
                yield owner

            with coordinator.begin() as following, patch.object(self.effects, "freeze", freeze):
                coordinator.call(following, ToolCall("write", ("following", True)))
                self.assertEqual(coordinator.finish(following).status, Status.BLOCKED)
                self.assertFalse(following.closed)
            with coordinator.read_head() as head:
                self.assertNotIn("following", self.observe(head))

    def test_a_failed_receipt_write_preserves_the_publication_and_fences_resends(self):
        with self.coordinator(self.start) as coordinator, coordinator.begin() as attempt:
            coordinator.call(attempt, ToolCall("write", ("published", True)))
            coordinator.call(attempt, DEFER)
            with patch.object(self.broker, "_exchange", return_value={"status": 200}) as send:
                with patch.object(self.journal, "settle", side_effect=sqlite3.OperationalError("disk")):
                    result = coordinator.finish(attempt)
                self.assertEqual(result.status, Status.INDETERMINATE)
                self.assertEqual(result.publication, attempt.publication)
                self.assertEqual(result.effects[0]["state"], "sending")
                with coordinator.read_head() as head:
                    self.assertTrue(self.observe(head)["published"])
                with coordinator.begin() as later:
                    coordinator.call(later, ToolCall("write", ("later", True)))
                    self.assertEqual(coordinator.finish(later).status, Status.BLOCKED)
                with self.assertRaises(AuthorityBlocked):
                    self.effects.drain()
                send.assert_called_once()
                self.assertEqual(coordinator.effect_receipts(result.publication)[0]["state"], "indeterminate")
