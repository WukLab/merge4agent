"""Exercise the Claude Code transport without provider credentials."""

from contextlib import ExitStack, contextmanager, redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import socket
import sys
from tempfile import TemporaryDirectory
from textwrap import dedent
from threading import Event, Lock
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from uuid import uuid4

from tmerge.runtime.replay import ToolCall, run_trace

from .orchestration import IncompletePublication, replay
from .claude_code import Channel, Job, RemoteClaude, relay
from .codex_cli import workspace_mcp, mcp_message
from .session_resume import claude_cut


class ClaudeRelayTests(unittest.TestCase):
    def test_two_concurrent_sessions_route_shell_calls_to_their_attempts(self):
        driver = dedent("""
            from concurrent.futures import ThreadPoolExecutor
            from types import SimpleNamespace
            import json
            from tmerge.harness.claude_code import RemoteClaude

            client = RemoteClaude()
            def run(actor):
                def invoke(call):
                    if call.name == "shell":
                        assert call.args == (actor,), (actor, call)
                        return {"actor": actor}
                    assert call.name == "done"
                return client.run(SimpleNamespace(prompt=actor), invoke, "test", "low", 2)

            with ThreadPoolExecutor(max_workers=2) as workers:
                actors = list(workers.map(run, ("first", "second")))
            client.channel.send({"actors": actors})
        """)

        def agent(event, tool_call):
            return tool_call(event["prompt"]) | {"completed": True}

        output = StringIO()
        with redirect_stdout(output):
            relay([sys.executable, "-c", driver], agent)
        self.assertEqual(json.loads(output.getvalue()), {"actors": [
            {"actor": "first", "completed": True, "shell_calls": 1},
            {"actor": "second", "completed": True, "shell_calls": 1},
        ]})

    def test_a_closed_attempt_never_executes_a_queued_shell_call(self):
        output = StringIO()
        remote = RemoteClaude.__new__(RemoteClaude)
        remote.active = {}
        remote.lock = Lock()
        remote.channel = Channel(output)

        def invoke(call):
            self.fail(f"Closed attempt executed {call}")

        job = Job(invoke)
        remote.shell({"job": "closed", "call": "late", "command": "pwd"}, job)
        self.assertEqual(json.loads(output.getvalue()), {
            "kind": "claude_shell_result", "call": "late", "failure": "ConnectionError",
        })
        self.assertEqual(job.shell_calls, 0)


class CommercialMCPTests(unittest.TestCase):
    def test_tool_receipts_and_limit_survive_bridge_shutdown(self):
        request = {"method": "tools/call", "params": {
            "name": "shell", "arguments": {"command": "pwd"},
        }}
        calls = []
        with workspace_mcp({"turn_limit": 1}, calls.append) as (directory, _, names, stats):
            path = str(Path(directory) / "s")
            results = [mcp_message(request, path, names), mcp_message(request, path, names)]
            self.assertEqual(stats, {"tool_calls": 1, "tool_failed": True, "capped": True})
        self.assertEqual(calls, [ToolCall("shell", ("pwd",))])
        self.assertEqual([receipt["isError"] for receipt in results], [False, True])
        with socket.socket(socket.AF_UNIX) as client, self.assertRaises(FileNotFoundError):
            client.connect(path)


class ClaudeTranscriptTest(unittest.TestCase):
    def test_cut_keeps_issuing_decision_and_substitutes_only_the_observation(self):
        session, parent = str(uuid4()), str(uuid4())
        tool = {"type": "tool_use", "id": "call-x", "name": "mcp__workspace__shell"}
        result = {"type": "tool_result", "tool_use_id": "call-x",
                  "content": [{"type": "text", "text": '{"value": 1}'}]}
        messages = [
            {"type": "assistant", "uuid": parent, "message": {"id": "msg-1", "content": [tool]}},
            {"type": "user", "parentUuid": parent, "message": {"role": "user", "content": [result]}},
        ]
        with TemporaryDirectory() as directory:
            root = Path(directory)
            folder = root / "projects" / "fixture"
            folder.mkdir(parents=True)
            transcript = folder / f"{session}.jsonl"

            def save(entries):
                text = "".join(json.dumps(item) + "\n" for item in entries)
                transcript.write_text(text)
                return text

            original = save(messages)
            cut = {"session_id": session, "call_index": 0, "expected": {"value": 1},
                   "observation": {"value": 2}}
            selected = claude_cut(root, cut)
            self.assertEqual(selected.assistant, parent)
            self.assertEqual(selected.retained_turns, 1)
            self.assertEqual(claude_cut(None, cut, project=folder), selected)
            self.assertEqual(selected.message["content"][0]["tool_use_id"], "call-x")
            self.assertEqual(json.loads(selected.message["content"][0]["content"][0]["text"]), {"value": 2})
            self.assertEqual(transcript.read_text(), original)
            self.assertIsNone(claude_cut(root, dict(cut, expected={"value": 0})))
            parallel = deepcopy(messages)
            parallel[0]["message"]["content"].append({**tool, "id": "call-y"})
            save(parallel)
            self.assertIsNone(claude_cut(root, cut))


class ClaudeReplayMetricsTest(unittest.TestCase):
    def test_continuation_keeps_prefix_effects_once_and_sees_the_current_head(self):
        publisher_finished = Event()

        class Workspace:
            replay_mismatch = None

            @contextmanager
            def fork(self, owner):
                yield owner.copy()

            def siblings(self, owner, scopes):
                return [scope.enter_context(self.fork(owner)) for scope in scopes]

            def require_quiescent(self, owner):
                if owner.get("source") == 9:
                    publisher_finished.set()

            def execute(self, owner, calls, expected=None):
                def invoke(call):
                    if call.name == "read":
                        return owner.get("source", 0)
                    if call.name == "prefix":
                        owner["prefix_writes"] = owner.get("prefix_writes", 0) + 1
                    elif call.name == "publish":
                        owner["source"] = 9
                    elif call.name == "answer":
                        owner["answer"], = call.args
                    return True

                return run_trace(calls, invoke, expected)

        def run(task, invoke):
            if task.name == "publisher":
                invoke(ToolCall("publish"))
            else:
                invoke(ToolCall("prefix"))
                invoke(ToolCall("answer", (invoke(ToolCall("read")),)))
                self.assertTrue(publisher_finished.wait(timeout=5))
            return {"completed": True, "model_turns": 3, "resume_session_id": "fixture"}

        def resume(task, invoke, cut):
            self.assertEqual((cut["call_index"], cut["expected"], cut["observation"]), (1, 0, 9))
            invoke(ToolCall("answer", (cut["observation"],)))
            return {"completed": True, "model_turns": 1, "retained_model_turns": 2}

        tasks = [SimpleNamespace(name="publisher"), SimpleNamespace(name="peer")]
        with ExitStack() as scope:
            head, result = replay(Workspace(), {}, run, tasks, scope, resume=resume)
            self.assertEqual(head, {"source": 9, "prefix_writes": 1, "answer": 9})
        self.assertTrue(result["actors"]["peer"]["retry"]["resumed_at_divergence"])
        self.assertEqual(result["actors"]["peer"]["reused_model_turns"], 2)

    def test_failed_native_continuation_falls_back_on_a_clean_child(self):
        class Workspace:
            replay_mismatch = None

            def __init__(self):
                self.checks = []
                self.forks = []

            def require_quiescent(self, owner):
                self.checks.append(owner)

            @contextmanager
            def fork_checked(self, owner, *, handoff_trace=None):
                self.forks.append(owner)
                yield owner.copy()

            @contextmanager
            def fork(self, owner):
                self.require_quiescent(owner)
                with self.fork_checked(owner) as fork:
                    yield fork

            def execute(self, owner, calls, expected=None):
                def invoke(call):
                    if call.name == "write":
                        owner["value"], = call.args
                    return owner["value"]

                return run_trace(calls, invoke, expected)

        def attempt(task, invoke):
            invoke(ToolCall("write", (task.value,)))
            return {"completed": True, "model_turns": 1}

        def continuation(task, invoke):
            self.assertEqual(invoke(ToolCall("read")), 1)
            invoke(ToolCall("write", (2,)))
            return {"completed": False, "model_turns": 1, "resume_unavailable": True,
                    "resume_reason": "test unsupported cut"}

        def fallback(task, invoke):
            self.assertEqual(invoke(ToolCall("read")), 1)
            return {"completed": False, "model_turns": 1}

        tasks = [SimpleNamespace(name="leader", value=1), SimpleNamespace(name="peer", value=3)]
        start, leader, peer = {"value": 0}, {"value": 0}, {"value": 0}
        workspace = Workspace()
        def recover(task, invoke):
            self.assertEqual(invoke(ToolCall("read")), 1)
            return attempt(task, invoke)

        with ExitStack() as scope:
            head, outcome = replay(workspace, start, attempt, tasks, scope, prepared=(leader, peer),
                                   recorded_first="leader", handoff=continuation,
                                   handoff_fallback=fallback, retry_run=recover)
            self.assertEqual(head, {"value": 3})
            self.assertEqual(outcome["actors"]["peer"]["retry"]["native_fallback"], "test unsupported cut")
            self.assertEqual(outcome["actors"]["peer"]["recovery"]["path"], "fresh-session")

    def test_incomplete_draft_recovers_or_fails_without_returning_a_partial_head(self):
        class Workspace:
            replay_mismatch = None

            @contextmanager
            def fork(self, owner):
                yield owner.copy()

            def require_quiescent(self, owner):
                pass

            def execute(self, owner, calls, expected=None):
                def run(call):
                    owner[call.name] = True
                    return "stable"

                return run_trace(calls, run, expected)

        tasks = [SimpleNamespace(name="winner"), SimpleNamespace(name="peer")]
        for deferred in (False, True):
            for recovery in ("native", "fresh", "exhausted"):
                with self.subTest(deferred=deferred, recovery=recovery), ExitStack() as scope:
                    resumed = []

                    def draft(task, invoke):
                        invoke(ToolCall(task.name))
                        return {"completed": task.name == "winner", "model_turns": 1}

                    def native(task, invoke):
                        resumed.append(task.name)
                        invoke(ToolCall("tentative"))
                        if recovery == "native":
                            invoke(ToolCall("peer"))
                            return {"completed": True, "retained_model_turns": 1}
                        return {"completed": False, "resume_unavailable": True}

                    def fresh(task, invoke):
                        invoke(ToolCall("peer"))
                        return {"completed": recovery != "exhausted", "model_turns": 1}

                    def execute():
                        return replay(Workspace(), {}, draft, tasks, scope, prepared=({}, {}),
                                      recorded_first="winner", handoff=draft if deferred else None,
                                      defer_handoff=deferred, retry_run=fresh, recover_native=native)

                    if recovery == "exhausted":
                        with self.assertRaises(IncompletePublication) as failure:
                            execute()
                        self.assertEqual(failure.exception.details["unpublished_tasks"], ["peer"])
                        self.assertIsNone(failure.exception.details["ready_at"])
                    else:
                        head, result = execute()
                        self.assertEqual(head.get("peer"), True)
                        self.assertIn("publication", result["actors"]["peer"])
                        self.assertEqual(result["actors"]["peer"]["recovery"]["path"],
                                         "native-resume" if recovery == "native" else "fresh-session")
                        if recovery == "fresh":
                            self.assertNotIn("tentative", head)
                    self.assertEqual(resumed, ["peer"])

    def test_deferred_handoff_rechecks_reads_issued_after_publication(self):
        for overlaps in (False, True):
            with self.subTest(overlaps=overlaps):
                promoted = Event()

                class Workspace:
                    replay_mismatch = None

                    @contextmanager
                    def fork(self, owner):
                        if owner.get("written"):
                            promoted.set()
                        yield owner.copy()

                    def require_quiescent(self, owner):
                        pass

                    def execute(self, owner, calls, expected=None):
                        def invoke(call):
                            if call.name == "publish":
                                owner["written"] = True
                            elif call.name == "read":
                                return owner.get("written", False) if overlaps else "stable"
                            elif call.name == "answer":
                                owner["answer"], = call.args
                            return True

                        return run_trace(calls, invoke, expected)

                tasks = [SimpleNamespace(name="leader"), SimpleNamespace(name="peer")]
                draft_results = {"completed": True, "model_turns": 2, "provider_requests": [{"status": 200}]}
                handoffs = []

                def run(task, invoke):
                    if task is tasks[0]:
                        invoke(ToolCall("publish"))
                    else:
                        self.assertTrue(promoted.wait(5))
                        invoke(ToolCall("answer", (invoke(ToolCall("read")),)))
                    return draft_results

                def handoff(task, invoke):
                    handoffs.append(task.name)
                    invoke(ToolCall("answer", (invoke(ToolCall("read")),)))
                    return draft_results

                with ExitStack() as scope:
                    head, result = replay(Workspace(), {}, run, tasks, scope, prepared=({}, {}),
                                          handoff=handoff, defer_handoff=True)
                    self.assertEqual(head["answer"], True if overlaps else "stable")
                if overlaps:
                    self.assertEqual(handoffs, ["peer"])
                    self.assertEqual(result["deferred_divergence_tool"], "read")
                else:
                    self.assertEqual(handoffs, [])
                    self.assertTrue(result["deferred_whole_draft"])

    def test_read_handoff_checks_current_and_later_receipts_and_gates_startup(self):
        from tmerge.harness.protocol import HandoffNotNeeded

        for route in ("online-at-publication", "online-after-publication", "validated-whole-draft"):
            with self.subTest(route=route), ExitStack() as scope:
                first_read = Event()
                idle_client = Event()
                checked_head = Event()
                queried = []
                abandoned = []

                class Workspace:
                    replay_mismatch = None

                    @contextmanager
                    def fork(self, owner):
                        if owner.get("committed"):
                            checked_head.set()
                        yield owner.copy()

                    def require_quiescent(self, owner):
                        if owner.get("committed"):
                            assert idle_client.wait(5)

                    def execute(self, owner, calls, expected=None):
                        def perform(call):
                            if call.name == "publish":
                                owner["committed"] = True
                            elif call.name in ("first-read", "later-read"):
                                changed = ((call.name == "first-read" and route == "online-at-publication")
                                           or (call.name == "later-read" and route == "online-after-publication"))
                                return bool(owner.get("committed")) if changed else "stable"
                            elif call.name == "answer":
                                owner["answer"], = call.args
                            return None

                        return run_trace(calls, perform, expected)

                tasks = [SimpleNamespace(name="leader"), SimpleNamespace(name="peer")]
                draft_metrics = {"completed": True, "model_turns": 2, "provider_requests": [{"status": 200}]}

                def run(task, invoke):
                    if task is tasks[0]:
                        self.assertTrue(first_read.wait(5))
                        invoke(ToolCall("publish"))
                    else:
                        first = invoke(ToolCall("first-read"))
                        first_read.set()
                        self.assertTrue(checked_head.wait(5))
                        later = invoke(ToolCall("later-read"))
                        invoke(ToolCall("answer", ([first, later],)))
                    return draft_metrics

                def handoff(task, invoke):
                    idle_client.set()
                    try:
                        invoke.wait_ready()
                    except HandoffNotNeeded:
                        abandoned.append(task.name)
                        return {"completed": False}
                    self.assertTrue(checked_head.is_set())
                    queried.append(task.name)
                    first = invoke(ToolCall("first-read"))
                    later = invoke(ToolCall("later-read"))
                    invoke(ToolCall("answer", ([first, later],)))
                    return draft_metrics

                head, result = replay(Workspace(), {}, run, tasks, scope, prepared=({}, {}), handoff=handoff,
                                      read_handoff=True, overlap_startup=True,
                                      invalidation=lambda *_: {"observed_overlap": True})
                self.assertEqual(result["read_handoff_route"], route)
                self.assertEqual(result["handoff_boundary_receipts"], 1)
                self.assertTrue(head["committed"])
                if route == "validated-whole-draft":
                    self.assertEqual(queried, [])
                    self.assertEqual(abandoned, ["peer"])
                    self.assertEqual(head["answer"], ["stable", "stable"])
                else:
                    self.assertEqual(queried, ["peer"])
                    self.assertEqual(abandoned, [])
                    expected = [True, "stable"] if route == "online-at-publication" else ["stable", True]
                    self.assertEqual(head["answer"], expected)

    def test_successful_peer_replay_retains_reported_model_turns(self):
        class Workspace:
            replay_mismatch = None

            @contextmanager
            def fork(self, owner):
                yield object()

            def siblings(self, owner, scopes):
                return [scope.enter_context(self.fork(owner)) for scope in scopes]

            def require_quiescent(self, owner):
                pass

            def execute(self, owner, calls, expected=None):
                return run_trace(calls, lambda call: {"done": True}, expected)

        def run(task, invoke):
            invoke(ToolCall("done"))
            return {"completed": True, "model_turns": 3}

        tasks = [SimpleNamespace(name="first"), SimpleNamespace(name="second")]
        with ExitStack() as scope:
            _, result = replay(Workspace(), object(), run, tasks, scope)
        self.assertEqual(
            sorted(record["reused_model_turns"] for record in result["actors"].values()), [0, 3],
        )


if __name__ == "__main__":
    unittest.main()
