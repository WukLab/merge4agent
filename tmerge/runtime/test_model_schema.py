import json
import unittest

from .model_schema import tool_schema_hash, tool_schema_summary


class ToolSchemaTests(unittest.TestCase):
    def test_prompt_and_transport_options_do_not_change_schema(self):
        request = {"tools": [{"name": "read"}], "messages": [{"content": "Read this."}]}
        revised = {**request, "messages": [{"content": "Read that."}],
                   "prompt_cache_key": "conversation", "stream": True}
        self.assertEqual(tool_schema_hash(request), tool_schema_hash(json.dumps(revised)))
        self.assertNotEqual(tool_schema_hash(request), tool_schema_hash({**request, "tool_choice": "required"}))

    def test_structured_output_and_property_order_are_preserved(self):
        schema = {"type": "object", "properties": {"start": {"type": "integer"}, "end": {"type": "integer"}}}
        reordered = {**schema, "properties": dict(reversed(tuple(schema["properties"].items())))}
        request = {"response_format": {"type": "json_schema", "json_schema": schema}}
        other = {"response_format": {"type": "json_schema", "json_schema": reordered}}
        self.assertNotEqual(tool_schema_hash(request), tool_schema_hash(other))
        self.assertNotEqual(tool_schema_hash(request), tool_schema_hash({"text": {"format": schema}}))

    def test_arm_fingerprint_accounts_for_schema_coverage(self):
        first = {"tool_schema_sha256": tool_schema_hash({})}
        second = {"tool_schema_sha256": tool_schema_hash({"tools": [{"name": "edit"}]})}
        both = tool_schema_summary([first, second, first])
        self.assertEqual((both["tool_schema_count"], both["tool_schema_requests"]), (2, 3))
        self.assertEqual(both["tool_schema_sha256"], tool_schema_summary([second, first])["tool_schema_sha256"])
        self.assertIsNone(tool_schema_summary([first, {}])["tool_schema_sha256"])
        self.assertIsNone(tool_schema_summary([])["tool_schema_sha256"])
        self.assertIsNone(tool_schema_hash(b"opaque scripted payload"))
