from unittest import TestCase

from examples.json_workspace import run


class JsonExampleTests(TestCase):
    def test_changed_read_rejects_the_draft_and_replay_uses_the_head(self):
        first_mismatch, committed = run()
        self.assertEqual(first_mismatch, 0)
        self.assertEqual(committed, {"count": 7, "summary": 7})
