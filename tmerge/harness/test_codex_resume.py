"""Native Codex transcript cut tests, with no provider or CLI."""

from copy import deepcopy
import json
import unittest

from tmerge.harness.codex_resume import ResumeUnavailable, first_tool_cut, native_wire_matches, validated_prefix
from tmerge.runtime.replay import ToolCall


class CodexCutTest(unittest.TestCase):
    def setUp(self):
        self.prompt = {"type": "message", "role": "user",
                       "content": [{"type": "input_text", "text": "The original task."}]}
        self.original = {"input": [self.prompt]}
        self.call = {"type": "function_call", "namespace": "mcp__workspace", "name": "read",
                     "call_id": "call_saved", "arguments": '{"object":"target"}'}
        self.result = {"type": "function_call_output", "call_id": "call_saved", "id": "fco_old",
                       "output": [{"type": "input_text", "text": "Wall time: 0.1 seconds\nOutput:"},
                                  {"type": "input_text", "text": '{"value": 1}'}]}
        self.following = {"input": [self.prompt, self.call, self.result]}
        self.catalog = {"read": {"inputSchema": {"required": ["object"], "properties": {"object": {}}}}}

    def cut(self, invoke):
        return first_tool_cut(json.dumps(self.original), json.dumps(self.following), self.catalog, invoke)

    def test_preserves_original_decision_and_replaces_only_its_result(self):
        old = deepcopy(self.following)
        calls = []

        def invoke(call):
            calls.append(call)
            return {"value": 2}

        prompt, tool, receipt = self.cut(invoke)
        self.assertEqual((prompt, tool), (self.prompt, self.call))
        self.assertEqual(calls, [ToolCall("read", ({"object": "target"},))])
        self.assertEqual(receipt["call_id"], "call_saved")
        self.assertNotEqual(receipt["id"], self.result["id"])
        self.assertEqual(json.loads(receipt["output"][1]["text"]), {"value": 2})
        self.assertEqual(self.following, old)

    def test_mismatched_call_ids_and_parallel_batches_do_not_invoke(self):
        self.result["call_id"] = "wrong"
        with self.assertRaises(ResumeUnavailable):
            self.cut(lambda _: self.fail("unexpected tool execution"))
        self.result["call_id"] = self.call["call_id"]
        self.following["input"].insert(2, {**self.call, "call_id": "second"})
        with self.assertRaises(ResumeUnavailable):
            self.cut(lambda _: self.fail("unexpected tool execution"))

    def test_native_shell_arguments_keep_the_public_tool_order(self):
        self.call.update(name="read-path", arguments='{"end":9,"path":"/app/input","start":2}')
        recorded = []

        def invoke(call):
            recorded.append(call)
            return {"value": 2}

        names = ("path", "start", "end")
        catalog = {"read-path": {"inputSchema": {"required": names, "properties": dict.fromkeys(names)}}}
        first_tool_cut(json.dumps(self.original), json.dumps(self.following), catalog, invoke,
                       shell_arguments={"read-path": names})
        self.assertEqual(recorded, [ToolCall("read-path", ("/app/input", 2, 9))])

    def test_batch_reuses_commentary_and_old_envelopes_before_late_divergence(self):
        commentary = {"type": "message", "role": "assistant", "content": []}
        second_call = {**self.call, "call_id": "call_2", "arguments": '{"object":"a"}'}
        third_call = {**self.call, "call_id": "call_3", "arguments": '{"object":"b"}'}
        second = {**self.result, "id": "recorded_2", "call_id": "call_2"}
        third = {**self.result, "id": "recorded_3", "call_id": "call_3"}
        full = {"input": [*self.following["input"], commentary, second_call, third_call, third, second]}
        payloads = list(map(json.dumps, (self.original, self.following, full)))
        seen = []

        def invoke(call):
            target, = call.args
            seen.append(target["object"])
            return {"value": 2 if target["object"] == "b" else 1}

        prefix = validated_prefix(lambda i: payloads[i], self.catalog, invoke)
        self.assertEqual(seen, ["target", "b", "a"])
        self.assertEqual(prefix.decisions, 2)
        self.assertEqual(prefix.divergent_call_index, 1)
        self.assertEqual(prefix.items[:3], self.following["input"])
        self.assertEqual(prefix.items[3:6], [commentary, second_call, third_call])
        self.assertEqual([r["call_id"] for r in prefix.items[-2:]], ["call_3", "call_2"])
        self.assertTrue(all(r["id"] not in ("recorded_2", "recorded_3") for r in prefix.items[-2:]))

    def test_dispatch_witness_orders_batched_calls_independently_of_wire_order(self):
        second_call = {**self.call, "call_id": "second", "arguments": '{"object":"second"}'}
        second_result = {**self.result, "call_id": "second"}
        history = {"input": [self.prompt, self.call, second_call, self.result, second_result]}
        payloads = list(map(json.dumps, (self.original, history)))
        first = ToolCall("read", ({"object": "target"},))
        second = ToolCall("read", ({"object": "second"},))
        calls = []
        receipt = self.result["output"][1]["text"]

        def invoke(call):
            calls.append(call)
            return {"value": 2}

        prefix = validated_prefix(lambda i: payloads[i], self.catalog, invoke,
                                  observed=lambda i: ((second, receipt), (first, receipt))[i])
        self.assertEqual(calls, [second, first])
        self.assertEqual([r["call_id"] for r in prefix.items[-2:]], ["call_saved", "second"])

    def test_wire_guard_accepts_only_native_reasoning_null_omission(self):
        reasoning = {"type": "reasoning", "id": "rs1", "encrypted_content": "signed",
                     "summary": [], "content": None}
        request = {"input": [self.prompt, reasoning, self.call, self.result]}
        payloads = list(map(json.dumps, (self.original, request)))
        prefix = validated_prefix(lambda i: payloads[i], self.catalog, lambda _: {"value": 2})
        wire = deepcopy(prefix.items)
        del wire[1]["content"]
        self.assertTrue(native_wire_matches(wire, prefix))
        wire[1]["encrypted_content"] = "changed"
        self.assertFalse(native_wire_matches(wire, prefix))
        wire = deepcopy(prefix.items)
        wire[-1]["id"] = "different"
        self.assertFalse(native_wire_matches(wire, prefix))
        self.assertFalse(native_wire_matches([self.prompt, *prefix.items], prefix))

    def test_clipping_requires_the_full_original_and_preserves_the_visible_item(self):
        full = '{"payload": "safe middle and tail"}'
        clipped = '{"payload": "safe…3 tokens truncated…tail"}'
        self.result["output"][1]["text"] = clipped
        payloads = list(map(json.dumps, (self.original, self.following)))
        archived = ToolCall("read", ({"object": "target"},))
        next_request = lambda i: payloads[i] if i < 2 else None
        with self.assertRaisesRegex(ResumeUnavailable, "full draft MCP witness"):
            validated_prefix(next_request, self.catalog, lambda _: {"payload": "safe middle and tail"},
                             observed=lambda _: (archived, clipped), allow_clipped=True)
        prefix = validated_prefix(next_request, self.catalog, lambda _: {"payload": "safe middle and tail"},
                                  observed=lambda _: (archived, full), allow_clipped=True)
        self.assertEqual(prefix.clipped_receipts_kept, 1)
        self.assertEqual(prefix.items[-1], self.result)
        with self.assertRaisesRegex(ResumeUnavailable, "Cannot render a changed clipped receipt"):
            validated_prefix(next_request, self.catalog, lambda _: {"payload": "safe changed and tail"},
                             observed=lambda _: (archived, full), allow_clipped=True)

    def test_native_cut_keeps_original_clipped_item_before_later_divergence(self):
        full = '{"payload": "prefix middle suffix"}'
        self.result["output"][1]["text"] = '{"payload": "prefix…2 tokens truncated…suffix"}'
        call = {**self.call, "call_id": "later", "arguments": '{"object":"later"}'}
        receipt = {**self.result, "call_id": "later", "id": "later_result",
                   "output": [self.result["output"][0], {"type": "input_text", "text": '{"value": 1}'}]}
        last = {"input": [*self.following["input"], call, receipt]}
        payloads = list(map(json.dumps, (self.original, self.following, last)))
        witnesses = [(ToolCall("read", ({"object": "target"},)), full),
                     (ToolCall("read", ({"object": "later"},)), '{"value": 1}')]

        def invoke(request):
            target, = request.args
            return {"value": 2} if target["object"] == "later" else json.loads(full)

        prefix = validated_prefix(lambda i: payloads[i], self.catalog, invoke,
                                  observed=witnesses.__getitem__, allow_clipped=True)
        self.assertEqual(prefix.divergent_call_index, 1)
        self.assertEqual(prefix.clipped_receipts_kept, 1)
        self.assertEqual(prefix.items[2], self.result)
        self.assertTrue(native_wire_matches(prefix.items, prefix))

    def test_entire_unchanged_transcript_preserves_original_receipts(self):
        payloads = list(map(json.dumps, (self.original, self.following)))
        prefix = validated_prefix(lambda i: payloads[i] if i < 2 else None, self.catalog,
                                  lambda _: {"value": 1})
        self.assertIsNone(prefix.divergent_tool)
        self.assertEqual(prefix.items, self.following["input"])

    def test_identical_observation_does_not_report_a_native_resume(self):
        with self.assertRaises(ResumeUnavailable):
            self.cut(lambda _: {"value": 1})


if __name__ == "__main__":
    unittest.main()
