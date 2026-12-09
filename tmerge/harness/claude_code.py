"""Run Claude Code locally with its shell attached to a remote workspace run."""

import argparse
import asyncio
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack, nullcontext
from dataclasses import dataclass, field
from importlib.metadata import version
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Lock, Thread
from uuid import uuid4

from tmerge.harness.protocol import HandoffNotNeeded
from tmerge.runtime.lifecycle import mark, span, spawn_timing
from tmerge.runtime.replay import ToolCall

TOOL = "mcp__workspace__shell"
INSTRUCTIONS = (
    "Work in the workspace container through the shell tool. Each command uses a fresh "
    "noninteractive shell in /app. Files persist. Keep the provided task inputs intact. "
    "The workspace has no internet. Check your work before reporting completion."
)


class Channel:
    def __init__(self, output):
        self.output = output
        self.lock = Lock()

    def send(self, message):
        with self.lock:
            print(json.dumps(message), file=self.output, flush=True)


@dataclass
class Job:
    invoke: object
    answer: Future = field(default_factory=Future)
    lock: Lock = field(default_factory=Lock)
    shell_calls: int = 0
    timing: list | None = None
    wait_workspace: object = None


class RemoteClaude:
    """Host the tool on the same side of the SSH connection as its checkpoint."""

    def __init__(self):
        self.channel = Channel(sys.stdout)
        self.active = {}
        self.lock = Lock()
        self.closed = False
        Thread(target=self.receive, daemon=True).start()

    def receive(self):
        try:
            with ThreadPoolExecutor(max_workers=8) as tools:
                for line in sys.stdin:
                    event = json.loads(line)
                    job_id = event["job"]
                    with self.lock:
                        job = (self.active.pop(job_id, None) if event["kind"] == "result"
                               else self.active.get(job_id))
                    if job is None:
                        continue
                    if event["kind"] == "result":
                        tools.submit(self.complete, job, event)
                    elif event["kind"] == "shell":
                        tools.submit(self.shell, event, job)
                    elif event["kind"] == "wait_workspace":
                        tools.submit(self.control, event, job.wait_workspace)
        finally:
            with self.lock:
                self.closed = True
                for job in self.active.values():
                    if not job.answer.done():
                        job.answer.set_exception(ConnectionError("Claude Code relay closed"))

    @staticmethod
    def complete(job, event):
        with job.lock:
            job.answer.set_result(event)

    def control(self, event, action):
        reply = {"kind": "claude_shell_result", "call": event["call"]}
        try:
            if action is None:
                raise ConnectionError("No control callback for this job")
            reply["observation"] = action()
        except Exception as exc:
            reply["failure"] = type(exc).__name__
        self.channel.send(reply)

    def shell(self, event, job):
        mark(job.timing, "tool_server_received", call=event["call"])
        reply = {"kind": "claude_shell_result", "call": event["call"]}
        try:
            with job.lock:
                with self.lock:
                    if self.active.get(event["job"]) is not job:
                        raise ConnectionError("Claude Code attempt is closed")
                job.shell_calls += 1
                call = (ToolCall(event["tool"], tuple(event["args"])) if "tool" in event
                        else ToolCall("shell", (event["command"],)))
                if coordinated_call := getattr(job.invoke, "coordinated_call", None):
                    response = coordinated_call(call, event.get("decision_epoch", 0))
                else:
                    response = job.invoke(call)
                reply["observation"] = response
        except Exception as exc:
            reply["failure"] = type(exc).__name__
        self.channel.send(reply)
        mark(job.timing, "tool_server_result_sent", call=event["call"])

    def run(self, task, invoke, model, effort, turn_limit, *, scope=None):
        scope = scope or {}
        job_id = uuid4().hex
        job = Job(invoke, timing=[] if scope.get("handoff_timing") else None,
                  wait_workspace=getattr(invoke, "wait_ready", None))
        with self.lock:
            if self.closed:
                raise ConnectionError("Claude Code relay closed")
            self.active[job_id] = job
        try:
            self.channel.send({"kind": "claude_run", "job": job_id, "prompt": task.prompt,
                               "model": model, "effort": effort, "turn_limit": turn_limit,
                               "branch": getattr(task, "name", task.prompt),
                               "timeout_s": getattr(task, "timeout_s", None),
                               **({"prepare_client": True} if job.wait_workspace is not None else {}), **scope})
            result = job.answer.result(timeout=660)
            mark(job.timing, "relay_result_received")
            if "failure" in result and "metrics" not in result:
                raise RuntimeError(f"Claude Code run could not start or finish ({result['failure']})")
            metrics = result["metrics"]
            if metrics["completed"]:
                with span(job.timing, "done_receipt"):
                    invoke(ToolCall("done"))
            if job.timing is not None:
                metrics["tool_server_timeline"] = job.timing
            return dict(metrics, shell_calls=job.shell_calls)
        finally:
            with self.lock:
                self.active.pop(job_id, None)
            # Fence previously dispatched calls before the driver can release this fork.
            with job.lock:
                pass



def trace_sdk_writes(client, trace):
    """Time SDK tool-result writes to the pinned CLI transport without altering bytes."""
    transport = client._transport
    original = transport.write

    async def write(data):
        try:
            message = json.loads(data)
        except (ValueError, TypeError):
            return await original(data)
        if not isinstance(message, dict):
            return await original(data)
        envelope = message.get("response", {}).get("response", {})
        result = envelope.get("mcp_response", {}).get("result", {}) if isinstance(envelope, dict) else {}
        if message.get("type") == "control_response" and isinstance(result, dict) and "content" in result:
            with span(trace, "sdk_tool_result_write"):
                return await original(data)
        return await original(data)

    transport.write = write

async def run_claude(executable, event, call_tool):
    from claude_agent_sdk import (
        ClaudeAgentOptions, ClaudeSDKClient, HookMatcher, ResultMessage, create_sdk_mcp_server, tool,
    )

    from .session_resume import claude_cut

    state = event.get("session_state")
    project = event.get("session_project")
    persist = state is not None or project is not None
    cut = None
    if request := event.get("resume_cut"):
        cut = (claude_cut(Path(state) if state else None, request, project=Path(project) if project else None)
               if persist else None)
        if cut is None:
            return {"completed": False, "resume_unavailable": True}

    trace = event.get("timing")
    tool_lock = asyncio.Lock()
    tool_failed = False

    async def perform(call):
        nonlocal tool_failed
        async with tool_lock:
            if tool_failed:
                raise RuntimeError("This workspace run is closed")
            mark(trace, "sdk_tool_received")
            try:
                result = await asyncio.to_thread(call_tool, call)
            except BaseException:
                tool_failed = True
                raise
            mark(trace, "sdk_tool_result_ready")
            return {"content": [{"type": "text", "text": json.dumps(result, sort_keys=True)}]}

    @tool("shell", "Run bash in the isolated working directory /app.", {"command": str})
    async def shell(arguments):
        return await perform(arguments["command"])

    available = [shell]
    allowed = [f"mcp__workspace__{item.name}" for item in available]

    async def tool_guard(data, _tool_id, _context):
        if data["tool_name"] in allowed:
            return {}
        return {"hookSpecificOutput": {
            "hookEventName": "PreToolUse", "permissionDecision": "deny",
            "permissionDecisionReason": "Only the workspace MCP tools are available.",
        }}

    with TemporaryDirectory(prefix="tmerge-claude-") as directory, ExitStack() as scope:
        mcp = create_sdk_mcp_server("workspace", tools=available)
        stats = None
        if "tool_catalog" in event:
            from .codex_cli import workspace_mcp

            _, config, names, stats = scope.enter_context(workspace_mcp(event, call_tool))
            mcp = {"type": "stdio", **config}
            allowed = [f"mcp__workspace__{name}" for name in names]
        environment = ({"ANTHROPIC_BASE_URL": event["gateway"], "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
                        "DISABLE_TELEMETRY": "1", "DISABLE_ERROR_REPORTING": "1", "DISABLE_AUTOUPDATER": "1",
                        "ENABLE_TOOL_SEARCH": "false", "ENABLE_CLAUDEAI_MCP_SERVERS": "false"}
                       if "gateway" in event else {})
        if "gateway" in event:
            environment.update(ANTHROPIC_API_KEY="local-gateway", ANTHROPIC_AUTH_TOKEN="",
                               CLAUDE_CODE_OAUTH_TOKEN="", OPENAI_API_KEY="", OPENAI_CODEX_API_KEY="",
                               CLAUDE_CODE_USE_BEDROCK="0",
                               CLAUDE_CODE_USE_VERTEX="0", CLAUDE_CODE_USE_FOUNDRY="0")
        if state is not None:
            environment["CLAUDE_CONFIG_DIR"] = state
        persistence = {} if persist else {"no-session-persistence": None}
        resume = ({"resume": cut.session, "fork_session": True, "resume_session_at": cut.assistant}
                  if cut is not None else {})
        options = ClaudeAgentOptions(
            cli_path=executable, cwd=event.get("harness_cwd", directory), model=event["model"],
            effort=event["effort"], max_turns=event["turn_limit"],
            system_prompt=event.get("instructions", INSTRUCTIONS),
            setting_sources=[], tools=[],
            allowed_tools=allowed, permission_mode="dontAsk",
            env=environment,
            strict_mcp_config=True,
            mcp_servers={"workspace": mcp},
            hooks={"PreToolUse": [HookMatcher(hooks=[tool_guard])]},
            extra_args={**persistence, "no-chrome": None, "disable-slash-commands": None},
            **resume,
        )
        deadline = min(600, event.get("timeout_s") or 600)
        mark(trace, "cli_connect_start")
        scope.callback(mark, trace, "cli_exit_end")
        with spawn_timing(trace, executable):
            async with asyncio.timeout(deadline), ClaudeSDKClient(options=options) as client:
                mark(trace, "cli_initialized")
                if trace is not None:
                    trace_sdk_writes(client, trace)
                if wait_workspace := event.get("wait_workspace"):
                    await asyncio.to_thread(wait_workspace)
                mark(trace, "cli_query_start")
                if cut is None:
                    await client.query(event["prompt"])
                else:
                    async def correction():
                        yield {"type": "user", "message": cut.message, "parent_tool_use_id": None}

                    await client.query(correction())
                async for message in client.receive_response():
                    if isinstance(message, ResultMessage):
                        mark(trace, "cli_turn_completed")
                        if tool_failed or (stats is not None and stats["tool_failed"]):
                            raise RuntimeError("The agent did not receive a recorded shell response")
                        return {
                            "model_turns": message.num_turns, "completed": not message.is_error,
                            "resolved_models": sorted(message.model_usage or ()),
                            "reported_usage": message.usage, "harness_duration_s": message.duration_ms / 1000,
                            "harness_api_s": message.duration_api_ms / 1000,
                            "cost_usd": message.total_cost_usd,
                            "stop": message.subtype,
                            **({"resume_session_id": message.session_id} if persist else {}),
                            **({"resumed_at_divergence": True, "retained_model_turns": cut.retained_turns}
                               if cut is not None else {}),
                            "capped": "max_turns" in message.subtype or bool(stats is not None and stats["capped"]),
                        }
        raise RuntimeError("Claude Code ended without a result")


def relay(launch, execute, *, run_policy=None, upstream=None, credential=None, recorded_cwd=None):
    from hashlib import sha256
    from tmerge.harness.reply_gateway import annotate_event, close_run, record_harness

    credentials = {"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN",
                   "OPENAI_API_KEY", "OPENAI_CODEX_API_KEY"}
    environment = {key: value for key, value in os.environ.items() if key not in credentials}
    cwd_scope = TemporaryDirectory(prefix="tmerge-harness-") if recorded_cwd is None else nullcontext(recorded_cwd)
    with (cwd_scope as stable_cwd,
          TemporaryDirectory(prefix="tmerge-session-") as session_state,
          subprocess.Popen(launch, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                           text=True, env=environment) as process):
        channel = Channel(process.stdin)
        pending, lock = {}, Lock()
        ledgers = {}
        from .session_resume import seed_claude_identity

        seed_claude_identity(Path(session_state))

        def run(event):
            job = event["job"]

            trace = [] if event.get("handoff_timing") else None

            def tool_exchange(kind, **fields):
                call, answer = uuid4().hex, Future()
                with lock:
                    pending[call] = answer
                try:
                    mark(trace, "relay_sent", call=call, kind=kind)
                    channel.send({"kind": kind, "job": job, "call": call, **fields})
                    response = answer.result(timeout=150)
                    mark(trace, "relay_received", call=call, kind=kind)
                finally:
                    with lock:
                        pending.pop(call, None)
                if "failure" in response:
                    error = response["failure"]
                    if kind == "wait_workspace" and error == "HandoffNotNeeded":
                        raise HandoffNotNeeded("The draft validated without a new session")
                    raise RuntimeError(f"Workspace tool failed ({error})")
                return response["observation"]

            def call_tool(command):
                fields = ({"tool": command.name, "args": command.args} if isinstance(command, ToolCall)
                          else {"command": command})
                reply = tool_exchange("shell", **fields)
                if ledger is not None and event.get("codex_native_resume") and handoff_stage == "draft":
                    ledger.observe_native_tool(command, reply)
                return reply

            if trace is not None:
                event = {**event, "timing": trace}
            if event.get("prepare_client"):
                event = {**event, "wait_workspace": lambda: tool_exchange("wait_workspace")}
            result = {"job": job, "kind": "result"}
            captured = []
            run_id = event.get("run_id")
            ledger = None
            handoff_stage = event.get("handoff_stage")
            branch = event.get("branch")
            native_codex_handoff = False
            try:
                if run_policy is None:
                    result["metrics"] = execute(event, call_tool)
                else:
                    affinity = sha256((event["model"] + "\0" + event["prompt"]).encode()).hexdigest()
                    if handoff_stage is not None:
                        from tmerge.harness.draft_replies import DraftReplies

                        with lock:
                            key = run_id, branch
                            ledger = ledgers.setdefault(key, DraftReplies())
                    save_session = event.get("save_resume_session") or event.get("resume_cut")
                    native_codex_handoff = event.get("codex_native_resume") and handoff_stage == "handoff"
                    expected_prefix = []
                    wire_checked = False
                    wire_refused = False

                    def check_native_wire(body):
                        nonlocal wire_checked, wire_refused
                        from .codex_resume import native_wire_matches

                        with lock:
                            if not wire_checked:
                                wire_refused = not expected_prefix or not native_wire_matches(
                                    body.get("input"), expected_prefix[0])
                                wire_checked = True
                            return not wire_refused

                    if native_codex_handoff:
                        event = {**event, "native_draft_history": ledger.native_request,
                                 "native_draft_tool": ledger.native_tool, "native_draft_finished": ledger.native_finished,
                                 "native_recovery_cut": ledger.native_recovery_cut,
                                 "retire_native_draft": ledger.retire, "native_prefix_witness": expected_prefix.append}
                    with record_harness(run_policy, run_id, branch, upstream,
                                        affinity=affinity, credential=credential,
                                        response_cap=event.get("response_cap"),
                                        draft_replies=None if native_codex_handoff else ledger,
                                        handoff_stage=handoff_stage,
                                        handoff_trace=trace,
                                        native_wire_guard=check_native_wire if native_codex_handoff else None,
                                        capture_native_history=bool(event.get("codex_native_resume")
                                                                    and handoff_stage == "draft")) as (url, captured):
                        result["metrics"] = execute({**event, "gateway": url, "harness_cwd": stable_cwd,
                                                     "offline_provider": not run_policy.payable,
                                                     "session_state": session_state if save_session else None}, call_tool)
                    if wire_refused:
                        result["metrics"] = {"completed": False, "resume_unavailable": True,
                                             "resume_reason": "Pinned client changed retained transcript before dispatch"}
                    if not captured and not (result["metrics"].get("resume_unavailable")
                                             or result["metrics"].get("validated_whole_draft")
                                             or (not run_policy.payable and result["metrics"].get("offline_draft_trace"))):
                        raise RuntimeError("The harness bypassed the scoped provider gateway")
                    result["metrics"]["provider_requests"] = captured
                    if ((event.get("resume_cut") or result["metrics"].get("native_cut"))
                            and not result["metrics"].get("resume_unavailable")):
                        result["metrics"]["resumed_at_divergence"] = True
            except HandoffNotNeeded:
                result["metrics"] = {"completed": False, "handoff_cancelled": True, "provider_requests": []}
            except Exception as exc:
                result["failure"] = type(exc).__name__
                print(f"Claude Code workspace run failed ({type(exc).__name__})", file=sys.stderr)
                if event.get("resume_cut") and not captured:
                    result["metrics"] = {"completed": False, "resume_unavailable": True}
                elif captured or type(exc) is TimeoutError:
                    from traceback import extract_tb

                    frames = extract_tb(exc.__traceback__)
                    result["metrics"] = {"completed": False, "provider_requests": captured,
                                         "attempt_failure": {"type": type(exc).__name__,
                                                             "errno": getattr(exc, "errno", None),
                                                             "site": frames[-1].name if frames else None}}
                    if event.get("resume_cut"):
                        result["metrics"]["resumed_at_divergence"] = True
            finally:
                if ledger is not None:
                    if handoff_stage == "draft":
                        metrics = result.get("metrics", {})
                        native_completed = bool(
                            event.get("codex_native_resume") and metrics.get("completed") and not metrics.get("capped")
                            and not run_policy.stopped.is_set() and not run_policy.missing.is_set()
                        )
                        ledger.close(native_completed=native_completed)
                    else:
                        metrics = result.get("metrics", {})
                        if not (metrics.get("handoff_cancelled")
                                or (native_codex_handoff and metrics.get("resume_unavailable"))):
                            ledger.retire()
            if isinstance(result.get("metrics"), dict):
                if run_policy is not None and (run_policy.stopped.is_set() or run_policy.missing.is_set()):
                    result["metrics"]["completed"] = False
                if result.get("failure") in ("TimeoutError", "TimeoutExpired"):
                    result["metrics"].update(completed=False, capped=True)
            if trace is not None:
                result.setdefault("metrics", {"completed": False})["client_gateway_timeline"] = trace
            channel.send(result)

        try:
            with ThreadPoolExecutor(max_workers=4) as sessions:
                jobs = []
                for line in process.stdout:
                    event = json.loads(line)
                    kind = event.get("kind")
                    if kind == "claude_run":
                        jobs.append(sessions.submit(run, event))
                    elif kind == "claude_shell_result":
                        with lock:
                            answer = pending.get(event["call"])
                        if answer is not None:
                            answer.set_result(event)
                    else:
                        if run_policy is not None:
                            event = annotate_event(event, run_policy)
                        print(json.dumps(event), flush=True)
                with lock:
                    for answer in pending.values():
                        if not answer.done():
                            answer.set_exception(ConnectionError("Workspace shell disconnected"))
                for job in jobs:
                    job.result()
        finally:
            process.stdin.close()
        if run_policy is not None:
            close_run(run_policy)
            if run_policy.missing.is_set() or run_policy.stopped.is_set():
                raise SystemExit(2)
        if process.wait():
            raise SystemExit(process.returncode)
