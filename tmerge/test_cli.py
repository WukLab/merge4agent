from contextlib import nullcontext, redirect_stdout
from io import StringIO
from unittest import TestCase
from unittest.mock import patch

from tmerge.cli import main
from tmerge.harness.human_session import run_person
from tmerge.runtime.replay import ToolCall


class LaunchTests(TestCase):
    def test_launch_check_with_a_person_does_not_start_a_client(self):
        output = StringIO()
        with redirect_stdout(output), patch("tmerge.cli.shutil.which") as client:
            main(["run", "--check", "--harness", "codex-cli", "--image", "localhost/tmerge-shell",
                  "--output", "unused-test-output", "--prompt", "Read a file", "--person"])
        client.assert_not_called()
        self.assertEqual(output.getvalue().strip(), "Ready for 1 branch using codex-cli and one person.")

    def test_person_publishes_through_workspace_tools(self):
        commands = StringIO("cat greeting.txt\n.publish\n")
        output = StringIO()
        calls = []

        def invoke(call):
            calls.append(call)
            return {"stdout": "Hello"}

        with patch("tmerge.harness.human_session.open",
                   side_effect=[nullcontext(commands), nullcontext(output)]):
            self.assertTrue(run_person(invoke, restart=True)["completed"])
        self.assertEqual(calls, [ToolCall("shell", ("cat greeting.txt",)), ToolCall("done")])
        self.assertIn("latest version", output.getvalue())

    def test_default_launch_uses_live_calls_without_a_store_or_spend_limit(self):
        from unittest.mock import patch

        with (patch("tmerge.cli.shutil.which", return_value="/cli"),
              patch.dict("os.environ", OPENAI_API_KEY="mock"),
              patch("tmerge.harness.claude_code.relay") as relay):
            main(["run", "--harness", "codex-cli", "--image", "fixture", "--output", "unused-test-output",
                  "--prompt", "Read a file"])
        gateway = relay.call_args.kwargs["run_policy"]
        self.assertTrue(gateway.payable)
        self.assertIsNone(gateway.store)
        self.assertIsNone(gateway.spend)

    def test_replay_launch_opens_saved_database_without_a_key(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory

        from tmerge.harness.recordings import Recordings

        with (TemporaryDirectory() as directory, patch.dict("os.environ", {}, clear=True),
              patch("tmerge.cli.shutil.which", return_value="/cli"),
              patch("tmerge.harness.claude_code.relay") as relay):
            path = Path(directory) / "saved"
            Recordings(path)
            main(["run", "--harness", "claude-code", "--image", "fixture", "--output", "unused-test-output",
                  "--prompt", "Read a file", "--replay", str(path)])
        gateway = relay.call_args.kwargs["run_policy"]
        self.assertFalse(gateway.payable)
        self.assertTrue(gateway.store.readonly)
