from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from time import monotonic, sleep
import unittest
from urllib.request import Request, urlopen

from tmerge.harness.reply_cache import digest_request, stable_chat_payload
from tmerge.harness.recordings import Recordings
from tmerge.harness.reply_gateway import InferenceRun, record_harness


class CacheTests(unittest.TestCase):




    def test_static_prefix_and_affinity_persist_while_the_actor_appends_history(self):
        opening = [{"role": "system", "content": "Use the tool."}, {"role": "user", "content": "Original task"}]
        request = {"model": "gpt-5.4", "response_format": {"type": "json_object"}, "messages": opening}
        a = stable_chat_payload(json.dumps(request))
        b = stable_chat_payload(json.dumps({**request, "messages": opening + [{"role": "assistant", "content": "ok"}]}))
        self.assertEqual(json.loads(a)["prompt_cache_key"], json.loads(b)["prompt_cache_key"])
        self.assertTrue(b.startswith(a[:-2] + ","))
        self.assertNotEqual(digest_request(a), digest_request(b))






    def test_sse_replay_preserves_first_frame_spacing_and_usage(self):
        first = b'data: {"message":{"model":"claude-sonnet-5-5","usage":{"input_tokens":8}}}\n\n'
        final = b'data: {"type":"content_block_delta","delta":{"text":"ok"},"usage":{"output_tokens":2}}\n\n'
        upstream_calls = []

        class Upstream:
            status = 200
            headers = {"Content-Type": "text/event-stream"}

            def __enter__(self):
                return self

            def __exit__(self, *_):
                pass

            def __iter__(self):
                for part in (first, final):
                    sleep(.025)
                    yield from part.splitlines(keepends=True)

        def open_mock(request, timeout):
            upstream_calls.append(request.full_url)
            return Upstream()

        with TemporaryDirectory() as directory:
            root = Path(directory)
            wire = b'{"model":"claude-sonnet-5-5","max_tokens":10}'
            for mode in ("live", "replay"):
                # A new process would reopen the same SQLite store.
                run = InferenceRun(Recordings(root / "tape"), mode=mode)
                with record_harness(run, "run", mode, "https://mock.test", open_request=open_mock) as (url, usage):
                    started = monotonic()
                    with urlopen(Request(url + "/v1/messages", data=wire), timeout=2) as answer:
                        self.assertEqual(answer.readline(), first.splitlines(keepends=True)[0])
                        self.assertGreater(monotonic() - started, .018)
                        self.assertEqual(answer.read(), b"\n" + final)
                        self.assertGreater(monotonic() - started, .045)
                self.assertEqual(usage[0]["usage"], {"input_tokens": 8, "output_tokens": 2})
                self.assertEqual(usage[0]["replayed"], mode == "replay")
                self.assertGreaterEqual(usage[0]["first_token_s"], .045)
                if mode == "replay":
                    self.assertEqual(run.summary()["hits"], 1)
                    self.assertAlmostEqual(run.summary()["replayed_cost_usd"], .000036)
                    self.assertEqual(run.summary()["billed_cost_usd"], 0)
            self.assertAlmostEqual(run.summary()["replayed_cost_usd" if run.mode == "replay" else "billed_cost_usd"], .000036)
        self.assertEqual(upstream_calls, ["https://mock.test/v1/messages"])

    def test_final_follower_streams_while_the_original_provider_call_is_pending(self):
        data = b'data: {"message":{"model":"claude-sonnet-5-5","usage":{"input_tokens":8}}}\n\n'
        stop_frame = b'data: {"type":"message_stop","usage":{"output_tokens":2}}\n\n'
        first_live, first_shared, release = Event(), Event(), Event()
        provider_calls = []

        class Upstream:
            status = 200
            headers = {"Content-Type": "text/event-stream"}

            def __enter__(self):
                return self

            def __exit__(self, *_):
                pass

            def __iter__(self):
                sleep(.04)
                yield from data.splitlines(keepends=True)
                if not release.wait(4):
                    raise TimeoutError("Follower did not receive the in-flight stream")
                yield from stop_frame.splitlines(keepends=True)

        def open_mock(request, timeout):
            provider_calls.append(request.full_url)
            return Upstream()

        def consume(url, received=None):
            payload = b'{"model":"claude-sonnet-5-5","max_tokens":10}'
            started = monotonic()
            with urlopen(Request(url + "/v1/messages", data=payload), timeout=5) as answer:
                self.assertEqual(answer.readline(), data.splitlines(keepends=True)[0])
                self.assertGreaterEqual(monotonic() - started, .035)
                if received is not None:
                    received.set()
                self.assertEqual(answer.read(), b"\n" + stop_frame)

        with TemporaryDirectory() as directory:
            root = Path(directory)
            run = InferenceRun(Recordings(root / "tape"), mode="live")
            run_id = "run"
            with (record_harness(run, run_id, "branch-1", "https://mock.test", open_request=open_mock) as (a, first),
                  record_harness(run, run_id, "branch-2", "https://mock.test", open_request=open_mock) as (b, second),
                  ThreadPoolExecutor(max_workers=2) as pool):
                leader = pool.submit(consume, a, first_live)
                try:
                    self.assertTrue(first_live.wait(2))
                    follower = pool.submit(consume, b, first_shared)
                    self.assertTrue(first_shared.wait(2))
                    self.assertFalse(leader.done())
                finally:
                    release.set()
                leader.result()
                follower.result()
            self.assertEqual([first[0]["source"], second[0]["source"]], ["live", "shared"])
            self.assertFalse(second[0]["replayed"])
            self.assertEqual(len(provider_calls), 1)
            self.assertAlmostEqual(run.summary()["billed_cost_usd"], .000036)
            self.assertAlmostEqual(run.summary()["shared_cost_usd"], .000036)

    def test_gateway_keeps_credentials_at_dispatch_and_out_of_recordings(self):
        from unittest.mock import Mock

        secret = "test-provider-value"
        prompt = b'{"model":"gpt-5.4","max_output_tokens":5,"input":"Read a file."}'

        class Upstream(BytesIO):
            status = 200
            headers = {"Content-Type": "application/json", "Set-Cookie": secret}

        def provider(request, *, timeout):
            self.assertEqual(request.get_header("Authorization"), f"Bearer {secret}")
            self.assertNotIn(secret.encode(), request.data)
            return Upstream(json.dumps({"model": "gpt-5.4", "output": secret,
                                        "usage": {"input_tokens": 2, "output_tokens": 1}}).encode())

        with TemporaryDirectory() as directory:
            store = Recordings(Path(directory) / "saved")
            key = Mock(return_value=secret)
            with record_harness(InferenceRun(store), "run", "first", "https://mock.test",
                                credential=key, open_request=provider) as (url, _):
                wire = Request(url + "/v1/responses", data=prompt, headers={"Authorization": "client-placeholder"})
                with urlopen(wire, timeout=2) as answer:
                    self.assertNotIn("Set-Cookie", answer.headers)
                    self.assertNotIn(secret.encode(), answer.read())
            key.assert_called_once_with()
            recording = store.sample(store.digest(prompt, "/v1/responses"), 0, 0)
            self.assertNotIn(secret.encode(), recording.chunks[0][1])
            self.assertNotIn(secret.encode(), store.path.read_bytes())

            with record_harness(InferenceRun(store, mode="replay"), "run", "first", "https://mock.test",
                                credential=key, open_request=provider) as (url, _):
                with urlopen(Request(url + "/v1/responses", data=prompt), timeout=2) as answer:
                    self.assertEqual(answer.read(), recording.chunks[0][1])
            key.assert_called_once_with()
