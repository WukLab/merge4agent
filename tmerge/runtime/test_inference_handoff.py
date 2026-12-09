from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from threading import Event
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from .inference_handoff import DraftCancelled, DraftInference


def digest(payload):
    return sha256(payload.encode()).hexdigest()


class DraftInferenceTests(unittest.TestCase):
    def test_restart_prefix_excludes_inflight_and_superseded_replies(self):
        entered, release = Event(), Event()

        def request(payload):
            if payload == "second":
                entered.set()
                if not release.wait(3):
                    raise TimeoutError
            return payload, 0

        ledger = DraftInference(SimpleNamespace(request=request))
        ledger.request("first")
        self.assertIsNone(ledger.answered_prefix())
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(ledger.request, "second")
            try:
                self.assertTrue(entered.wait(3))
                ledger.close()
                prefix = ledger.answered_prefix()
                self.assertEqual(prefix.match_ready(0, digest("first")), "first")
                self.assertIsNone(prefix.match_ready(1, digest("second")))
                ledger.cancel()
            finally:
                release.set()
            with self.assertRaises(DraftCancelled):
                pending.result()
        self.assertIsNone(prefix.match_ready(1, digest("second")))
        self.assertIsNone(ledger.answered_prefix())

    def test_matching_times_registration_and_reply_waits_separately(self):
        registering, awaiting_reply, release = Event(), Event(), Event()
        timings = {}

        def request(_):
            if not release.wait(3):
                raise TimeoutError
            return "answer", 0

        ledger = DraftInference(SimpleNamespace(request=request), match_timings=timings)
        wait_for = ledger._changed.wait_for
        wait_started = iter((registering, awaiting_reply))

        def signal(ready):
            next(wait_started).set()
            return wait_for(ready)

        with patch.object(ledger._changed, "wait_for", side_effect=signal), ThreadPoolExecutor(2) as pool:
            match = pool.submit(ledger.match, 0, digest("prompt"))
            try:
                self.assertTrue(registering.wait(3))
                draft = pool.submit(ledger.request, "prompt")
                self.assertTrue(awaiting_reply.wait(3))
            except BaseException:
                ledger.close()
                raise
            finally:
                release.set()
            self.assertEqual(match.result(3), "answer")
            self.assertEqual(draft.result(3), ("answer", 0))
        self.assertEqual(set(timings), {"draft_registration_wait", "draft_reply_wait"})
        self.assertTrue(all(seconds > 0 for seconds in timings.values()))
        before = timings.copy()
        self.assertEqual(ledger.match(0, digest("prompt")), "answer")
        self.assertEqual(timings, before)

    def test_divergence_reports_the_original_and_current_request_once(self):
        differences = []
        provider = SimpleNamespace(request=lambda _: ("answer", 2))
        ledger = DraftInference(provider, on_divergence=lambda *detail: differences.append(detail))
        ledger.request("original")
        self.assertEqual(ledger.match(0, digest("original"), payload="original"), "answer")
        self.assertIsNone(ledger.match(0, digest("current"), payload="current"))
        self.assertIsNone(ledger.match(1, digest("another"), payload="another"))
        self.assertEqual(differences, [(0, "request-changed", "original", "current")])

    def test_provider_failure_closes_the_ledger(self):
        def fail(_):
            raise ConnectionError("provider failed")

        ledger = DraftInference(SimpleNamespace(request=fail))
        with self.assertRaisesRegex(ConnectionError, "provider failed"):
            ledger.request("input")
        self.assertIsNone(ledger.match(0, digest("input")))
        with self.assertRaises(DraftCancelled):
            ledger.request("additional")
        self.assertEqual(ledger.usage(), (1, 0))

    def test_changed_input_fences_future_calls_and_charges_inflight_reply(self):
        entered, release = Event(), Event()

        def request(_):
            entered.set()
            if not release.wait(3):
                raise TimeoutError
            return "answer", 12

        ledger = DraftInference(SimpleNamespace(request=request))
        with ThreadPoolExecutor(max_workers=1) as pool:
            old = pool.submit(ledger.request, "private prompt")
            try:
                self.assertTrue(entered.wait(3))
                self.assertIsNone(ledger.match(0, digest("new prompt")))
                with self.assertRaises(DraftCancelled):
                    ledger.request("another private turn")
                self.assertIsNone(ledger.match_ready(0, digest("private prompt")))
                self.assertEqual(ledger.usage(), (1, 0))
            finally:
                release.set()
            with self.assertRaises(DraftCancelled):
                old.result()
        self.assertEqual(ledger.match_ready(0, digest("private prompt")), "answer")
        self.assertIsNone(ledger.match_ready(0, digest("new prompt")))
        self.assertIsNone(ledger.match_ready(1, digest("another private turn")))
        with self.assertRaises(DraftCancelled):
            ledger.request("still fenced")
        self.assertEqual(ledger.usage(), (1, 12))

    def test_keep_alive_seals_the_prefix_without_fencing_the_recording(self):
        differences = []
        ledger = DraftInference(SimpleNamespace(request=lambda payload: (payload, 3)),
                                keep_alive=True, on_divergence=lambda *detail: differences.append(detail))
        ledger.request("original")
        self.assertIsNone(ledger.match(0, digest("changed")))
        self.assertEqual(ledger.request("after miss"), ("after miss", 3))
        self.assertIsNone(ledger.match(1, digest("after miss")))
        self.assertEqual(ledger.match_ready(1, digest("after miss")), "after miss")
        self.assertEqual(ledger.usage(), (2, 6))
        self.assertEqual(len(differences), 1)
        ledger.cancel()
        with self.assertRaises(DraftCancelled):
            ledger.request("after cancellation")

    def test_equal_current_request_uses_the_inflight_reply_once(self):
        entered, release = Event(), Event()

        def request(_):
            entered.set()
            if not release.wait(3):
                raise TimeoutError
            return "same", 8

        ledger = DraftInference(SimpleNamespace(request=request))
        with ThreadPoolExecutor(max_workers=2) as pool:
            old = pool.submit(ledger.request, "identical")
            try:
                self.assertTrue(entered.wait(3))
                continued = pool.submit(ledger.match, 0, digest("identical"))
                self.assertFalse(continued.done())
            finally:
                release.set()
            self.assertEqual(continued.result(), "same")
            self.assertEqual(old.result(), ("same", 8))
        ledger.close()
        self.assertIsNone(ledger.match(1, digest("additional")))
        self.assertEqual(ledger.usage(), (1, 8))

    def test_cancelled_provider_failure_leaves_the_replacement_authorized(self):
        entered, release = Event(), Event()

        def fail(_):
            entered.set()
            if not release.wait(3):
                raise TimeoutError
            raise ConnectionError("abandoned request failed")

        ledger = DraftInference(SimpleNamespace(request=fail))
        with ThreadPoolExecutor(max_workers=1) as pool:
            old = pool.submit(ledger.request, "stale")
            try:
                self.assertTrue(entered.wait(3))
                self.assertIsNone(ledger.match(0, digest("replacement")))
            finally:
                release.set()
            with self.assertRaises(DraftCancelled) as raised:
                old.result()
        self.assertIsInstance(raised.exception.__cause__, ConnectionError)
        self.assertEqual(ledger.usage(), (1, 0))
