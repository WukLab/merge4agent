import base64
from contextlib import closing
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from unittest import TestCase
from unittest.mock import patch
from uuid import uuid4

from tmerge.harness.recordings import Body, Recordings, pack
from tmerge.harness.reply_gateway import InferenceRun, ReplayMiss, live_run_key, usage_of
from tmerge.harness.spend_limit import FundingLimit, SpendLimit


ROUTE = "/v1/chat/completions"


def prompt(content="open row 42", **options):
    return json.dumps({"model": "gpt-5.4", "max_completion_tokens": 50, "reasoning_effort": "medium",
                       "messages": [{"role": "user", "content": content}], **options})


def completion(content):
    data = {"model": "gpt-5.4", "choices": [{"message": {"content": content}}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}}
    return Body(200, "application/json", .01, ((.02, json.dumps(data).encode()),), .02)


class RecordingPolicyTests(TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.store = Recordings(self.root / "tape")

    def forbidden(self):
        self.fail("A replay-only run contacted a provider")



    def test_timeout_is_retried_once_and_shared_at_recorded_latency(self):
        payload = prompt()
        run = InferenceRun(self.store, mode="live", spend=SpendLimit(1))
        calls = iter((Body(0, "application/json", None, (), error="TimeoutError"), completion("ok")))
        body, source, key = run.execute(ROUTE, payload, lambda: next(calls), run_id="run", retry_timeout=True)
        self.assertEqual((body.transport_retries, source), (1, "live"))
        started = monotonic()
        shared, source, _ = run.execute(ROUTE, payload, self.forbidden, run_id="run", retry_timeout=True)
        self.assertEqual((shared, source), (body, "shared"))
        self.assertGreaterEqual(monotonic() - started, body.elapsed_s)
        self.assertEqual(self.store.sample(key, 0, 0), body)
        self.assertEqual(run.summary()["live_calls"], 2)
        self.assertEqual(run.summary()["transport_retries"], 1)
        self.assertEqual(run.summary()["unresolved_live_costs"], 1)
        self.assertGreater(run.spend.status()["unsettled_reservations_usd"], 0)


    def test_digest_ignores_only_out_of_band_metadata(self):
        a = prompt(prompt_cache_key="prefix-one", metadata={"run_id": "a", "timestamp": 123,
                                                             "workspace_tmp_path": "/tmp/one", "allocated_id": 4})
        b = prompt(prompt_cache_key="prefix-two", metadata={"run_id": "b", "timestamp": 456,
                                                             "workspace_tmp_path": "/tmp/two", "allocated_id": 7})
        key = self.store.digest(a, ROUTE)
        self.assertEqual(key, self.store.digest(b, ROUTE))
        for changed in (prompt("open row 7"), prompt("May 10"), prompt(temperature=.3),
                        prompt(metadata={"application_mode": "delete"})):
            self.assertNotEqual(key, self.store.digest(changed, ROUTE))
        self.assertNotEqual(key, self.store.digest(a, "/v1/messages"))

    def test_claude_disposable_session_id_is_ignored_for_live_sharing(self):
        route = "/v1/messages"

        def anthro(device="same device", content="open row 42"):
            identifier = json.dumps({"device_id": device, "account_uuid": "same account",
                                     "session_id": str(uuid4())})
            return prompt(content, metadata={"user_id": identifier})

        a, b = anthro(), anthro()
        exact_a, exact_b = self.store.digest(a, route), self.store.digest(b, route)
        self.assertNotEqual(exact_a, exact_b)
        cached = live_run_key(route, a, exact_a)
        self.assertEqual(cached, live_run_key(route, b, exact_b))
        for other in (anthro(device="another device"), anthro(content="open row 8")):
            self.assertNotEqual(cached, live_run_key(route, other, self.store.digest(other, route)))
        self.assertEqual(live_run_key(ROUTE, a, exact_a), exact_a)

    def test_codex_run_sharing_keeps_observations_and_tool_identity(self):
        route = "/v1/responses"

        def codex(content="open row 42", call_id="call_1", *, reference=False):
            turn = str(uuid4())
            return json.dumps({
                "model": "gpt-5.4", "input": [
                    {"type": "message", "role": "user", "id": "msg_" + str(uuid4()),
                     "content": [{"type": "input_text", "text": content}]},
                    {"type": "function_call_output", "call_id": call_id, "output": "observed"},
                    *([{"type": "item_reference", "id": "msg_before"}] if reference else []),
                ],
                "client_metadata": {
                    "x-codex-installation-id": "same machine", "session_id": turn,
                    "x-codex-turn-metadata": json.dumps({"turn_id": turn, "model": "gpt-5.4"}),
                },
            })

        def key(request):
            exact = self.store.digest(request, route)
            return live_run_key(route, request, exact)

        self.assertEqual(key(codex()), key(codex()))
        self.assertNotEqual(key(codex()), key(codex("open row 8")))
        self.assertNotEqual(key(codex()), key(codex(call_id="call_2")))
        self.assertNotEqual(key(codex(reference=True)), key(codex(reference=True)))

    def test_unlimited_live_does_not_need_a_store_or_a_spend_limit(self):
        run = InferenceRun()
        body, source, _ = run.execute(ROUTE, prompt(), lambda: completion("live"))
        self.assertEqual((body, source), (completion("live"), "live"))
        self.assertIsNone(run.spend)
        self.assertIsNone(run.store)
        self.assertGreater(run.summary()["billed_cost_usd"], 0)

    def test_shared_replies_and_legacy_recordings_use_the_same_exact_digest(self):
        payload = prompt()
        writer = InferenceRun(self.store)
        first, source, digest = writer.execute(ROUTE, payload, lambda: completion("saved"),
                                               run_id="run", branch="first")
        self.assertEqual(source, "live")
        second, source, other = writer.execute(ROUTE, prompt(prompt_cache_key="other"), self.forbidden,
                                                run_id="run", branch="second")
        self.assertEqual((first, digest), (second, other))
        self.assertEqual(source, "shared")
        self.assertEqual(writer.summary()["first_sent_calls"], 1)

        with closing(self.store.connect()) as database, database:
            database.execute("DROP TABLE request_alias")
        reader = InferenceRun(Recordings(self.store.root, readonly=True), mode="replay")
        result, source, key = reader.execute(ROUTE, payload, self.forbidden, run_id="rerun", branch="first")
        self.assertEqual((result, source, key), (first, "replay", digest))
        self.assertEqual(reader.summary()["billed_cost_usd"], 0)

    def test_new_recording_replays_transport_session_metadata_only(self):
        route = "/v1/messages"

        def request(observation):
            user_id = json.dumps({"device_id": "device", "account_uuid": "account", "session_id": str(uuid4())})
            return prompt(observation, metadata={"user_id": user_id})

        live = InferenceRun(self.store)
        draft, _, key = live.execute(route, request("row 42"), lambda: completion("saved"))
        replay = InferenceRun(Recordings(self.store.root, readonly=True), mode="replay")
        answer, source, next_key = replay.execute(route, request("row 42"), self.forbidden)
        self.assertNotEqual(key, next_key)
        self.assertEqual((answer, source), (draft, "replay"))
        with self.assertRaises(ReplayMiss):
            replay.execute(route, request("row 7"), self.forbidden)

    def test_first_miss_never_contacts_the_provider(self):
        self.store.save(ROUTE, prompt(), completion("recorded"), {})
        run = InferenceRun(self.store, mode="replay")
        fresh = prompt("open row 7")
        key = self.store.digest(fresh, ROUTE)
        with self.assertRaisesRegex(ReplayMiss, key):
            run.execute(ROUTE, fresh, self.forbidden)
        diff = self.store.root / f"miss-{key}.diff"
        self.assertIn("open row 7", diff.read_text())
        self.assertEqual(diff.stat().st_mode & 0o777, 0o600)
        with self.assertRaises(ReplayMiss):
            run.execute(ROUTE, prompt(), self.forbidden)
        self.assertEqual(run.summary()["live_calls"], 0)

    def test_limit_refuses_a_request_before_dispatch(self):
        run = InferenceRun(spend=SpendLimit(.001))
        with self.assertRaises(FundingLimit):
            run.execute(ROUTE, prompt(), self.forbidden)
        self.assertEqual(run.summary()["live_calls"], 0)

    def test_backfill_retains_timing_and_ignores_digest_only_history(self):
        request = prompt().encode()
        body = completion("full")
        event = {"event": "provider-http-recording", "route": ROUTE,
                 "request_base64": base64.b64encode(request).decode(), "response": pack(body),
                 "usage": {"input_tokens": 10, "output_tokens": 5}}
        path = self.root / "history.jsonl"
        path.write_text(json.dumps({"sha256": self.store.digest(request, ROUTE)}) + "\n" + json.dumps(event))
        self.assertEqual(self.store.backfill([path]), 1)
        self.assertEqual(self.store.backfill([path]), 0)
        actual = self.store.sample(self.store.digest(request, ROUTE), 0, 0)
        self.assertEqual(actual.chunks, body.chunks)
        self.assertEqual(actual.headers_s, body.headers_s)
        self.assertEqual(actual.elapsed_s, body.elapsed_s)
