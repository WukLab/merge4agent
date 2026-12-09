"""Run codex exec against the same isolated workspace tool server."""

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import shutil
import socket
from socketserver import StreamRequestHandler, UnixStreamServer
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter

from tmerge.runtime.lifecycle import mark, span, spawn_timing
from tmerge.runtime.replay import ToolCall
from tmerge.runtime.socket_listener import socket_listener

from .claude_code import INSTRUCTIONS


TOOLS = {
    "shell": ("Run bash in the isolated working directory /app.", {"command": "string"}),
}


class CallHandler(StreamRequestHandler):
    def handle(self):
        try:
            request = json.loads(self.rfile.readline(256_000))
            observation = self.server.call_tool(ToolCall(request["name"], tuple(request["args"])))
            result = {"observation": observation}
        except (KeyError, ValueError, TypeError, RuntimeError, ConnectionError, TimeoutError) as error:
            result = {"error": type(error).__name__}
        self.wfile.write(json.dumps(result).encode() + b"\n")


def mcp_message(request, socket_path, available, catalog=None, *, timeout=150):
    method, params = request["method"], request.get("params", {})
    if method == "initialize":
        return {"serverInfo": {"name": "tmerge-workspace", "version": "1"},
                "protocolVersion": params.get("protocolVersion", "2024-11-05"), "capabilities": {"tools": {}}}
    if method == "ping":
        return {}
    if method == "tools/list":
        if catalog is not None:
            return {"tools": [{"name": name, **spec} for name, spec in catalog.items()]}
        return {"tools": [
            {"name": name, "description": TOOLS[name][0], "annotations": {"readOnlyHint": name != "shell"},
             "inputSchema": {
                "type": "object", "properties": {key: {"type": kind} for key, kind in TOOLS[name][1].items()},
                "required": list(TOOLS[name][1]), "additionalProperties": False}}
            for name in available
        ]}
    if method != "tools/call":
        raise NotImplementedError(method)
    name, arguments = params["name"], params.get("arguments", {})
    if not isinstance(arguments, dict) or name not in available:
        raise ValueError("Unknown tool or invalid arguments")
    if catalog is None:
        if set(arguments) != TOOLS[name][1].keys():
            raise ValueError("Invalid workspace arguments")
        values = [arguments[key] for key in TOOLS[name][1]]
    else:
        schema = catalog[name]["inputSchema"]
        if not set(schema.get("required", ())) <= arguments.keys() <= schema["properties"].keys():
            raise ValueError("Invalid workspace arguments")
        values = [arguments]
    command = {"name": name, "args": values}
    with socket.socket(socket.AF_UNIX) as conn:
        conn.settimeout(timeout)
        conn.connect(socket_path)
        conn.sendall(json.dumps(command).encode() + b"\n")
        with conn.makefile("rb") as stream:
            response = json.loads(stream.readline(256_000))
    failed = "error" in response
    content = [{"type": "text", "text": json.dumps(response if failed else response["observation"], sort_keys=True)}]
    return {"isError": failed, "content": content}


def stdio(socket_path, catalog_path=None):
    catalog = json.loads(Path(catalog_path).read_text()) if catalog_path else None
    available = tuple(catalog) if catalog is not None else ("shell",)
    for line in sys.stdin:
        request = json.loads(line)
        if "id" not in request:
            continue
        response = {"jsonrpc": "2.0", "id": request["id"]}
        try:
            response["result"] = mcp_message(request, socket_path, available, catalog)
        except NotImplementedError:
            response["error"] = {"code": -32601, "message": "Method not found"}
        except (KeyError, ValueError, OSError):
            response["error"] = {"code": -32602, "message": "Invalid workspace tool request"}
        print(json.dumps(response), flush=True)


@contextmanager
def workspace_mcp(event, call_tool):
    trace = event.get("timing")
    catalog = event.get("tool_catalog")
    with TemporaryDirectory(prefix="tmcli-", dir="/tmp") as directory:
        socket_path = str(Path(directory) / "s")
        with UnixStreamServer(socket_path, CallHandler) as server:
            stats = {"tool_calls": 0, "tool_failed": False, "capped": False}

            def perform(call):
                mark(trace, "mcp_tool_received")
                if stats["tool_calls"] >= event["turn_limit"]:
                    stats.update(tool_failed=True, capped=True)
                    raise RuntimeError("Workspace tool budget exhausted")
                stats["tool_calls"] += 1
                try:
                    return call_tool(call)
                except Exception:
                    stats["tool_failed"] = True
                    raise
                finally:
                    mark(trace, "mcp_tool_result_ready")

            server.call_tool = perform
            args = ["-m", __spec__.name, "--stdio", socket_path]
            if catalog is not None:
                path = Path(directory) / "catalog.json"
                path.write_text(json.dumps(catalog))
                args += ["--catalog", str(path)]
            available = list(catalog) if catalog is not None else ["shell"]
            config = {"command": sys.executable, "args": args,
                      "env": {"PYTHONPATH": str(Path(__file__).resolve().parents[2])}}
            with socket_listener(server, poll_interval=.5,
                                 trace=trace, close_phase="mcp_bridge_close"):
                yield directory, config, available, stats


def run_codex(executable, event, call_tool):
    began = perf_counter()
    with workspace_mcp(event, call_tool) as (directory, config, available, stats):
        mcp = ("mcp_servers.workspace={command=" + json.dumps(config["command"]) + ",args=" + json.dumps(config["args"])
               + ",env={PYTHONPATH=" + json.dumps(config["env"]["PYTHONPATH"])
               + f"}},required=true,tool_timeout_sec=150,default_tools_approval_mode=\"approve\",enabled_tools="
               + json.dumps(available) + "}")
        environment = {key: value for key, value in os.environ.items()
                       if key not in {"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN"}}
        provider = ()
        if "gateway" in event:
            environment["OPENAI_API_KEY"] = "local-gateway"
            environment.pop("OPENAI_CODEX_API_KEY", None)
            environment["OPENAI_BASE_URL"] = event["gateway"] + "/v1"
            provider = ("-c", 'model_provider="tmerge_gateway"', "-c", (
                'model_providers.tmerge_gateway={name="TMerge provider",wire_api="responses",'
                'env_key="OPENAI_API_KEY",requires_openai_auth=false,supports_websockets=false,base_url='
                + json.dumps(environment["OPENAI_BASE_URL"]) + "}"
            ))
        app_server = (
            executable, "--disable", "shell_tool", "--disable", "unified_exec",
            "--disable", "multi_agent", "--disable", "apps", "--disable", "skill_search",
            "--enable", "skip_host_skill_discovery", "-c", 'web_search="disabled"',
            "-c", mcp, *provider, "app-server", "--listen", "stdio://",
        )
        if history := event.get("native_draft_history"):
            from .codex_resume import ResumeUnavailable, run_prefix, run_session, validated_prefix

            timeout = min(600, event.get("timeout_s") or 600)
            if "gateway" not in event:
                raise ValueError("Native Codex handoff requires the scoped gateway")
            prefix, whole = None, False
            wait_workspace = event.get("wait_workspace")

            def prepare_prefix():
                nonlocal prefix, whole
                if wait_workspace is not None:
                    wait_workspace()

                def next_request(index):
                    with span(event.get("timing"), "codex_transcript_wait"):
                        return history(index, max(0, timeout - (perf_counter() - began)))
                catalog = event.get("tool_catalog")
                shell_arguments = None
                if catalog is None:
                    shell_arguments = {name: tuple(TOOLS[name][1]) for name in available}
                    catalog = {name: {"inputSchema": {"required": args, "properties": dict.fromkeys(args)}}
                               for name, args in shell_arguments.items()}
                with span(event.get("timing"), "codex_prefix_replay"):
                    prefix = validated_prefix(next_request, catalog, call_tool, shell_arguments=shell_arguments,
                                              observed=event["native_draft_tool"],
                                              allow_clipped=bool(event.get("codex_full_receipts")))
                if prefix.divergent_tool is None:
                    if event["native_draft_finished"](prefix.calls):
                        whole = True
                        return False
                    if not (event.get("recover_incomplete_draft") and prefix.calls
                            and event["native_recovery_cut"](prefix.calls)):
                        raise ResumeUnavailable("The full native draft did not finish with complete receipts")
                    from dataclasses import replace

                    # The last request has receipts but no confirmed answer.
                    prefix = replace(prefix, decisions=prefix.decisions - 1)
                if witness := event.get("native_prefix_witness"):
                    witness(prefix)
                event["retire_native_draft"]()
                return prefix.items

            try:
                environment["CODEX_HOME"] = directory
                if wait_workspace is not None:
                    with spawn_timing(event.get("timing"), executable):
                        passed, _ = run_session(app_server, environment, event["model"], event["harness_cwd"],
                                                event["effort"], timeout, prepare=prepare_prefix, trace=event.get("timing"))
                else:
                    items = prepare_prefix()
                    if not whole:
                        with spawn_timing(event.get("timing"), executable):
                            passed = run_prefix(app_server, environment, items, event["model"], event["harness_cwd"],
                                                event["effort"], max(.01, timeout - (perf_counter() - began)),
                                                trace=event.get("timing"))
            except (IndexError, KeyError, ValueError, TypeError, ResumeUnavailable, TimeoutError) as err:
                return {"completed": False, "resume_unavailable": True,
                        "resume_reason": str(err) if isinstance(err, ResumeUnavailable) else type(err).__name__}
            if whole:
                return {"completed": True, "validated_whole_draft": True,
                        "retained_model_turns": prefix.decisions, "validated_prefix_tools": prefix.calls,
                        "clipped_receipts_kept": prefix.clipped_receipts_kept, "tool_calls": prefix.calls}
            return {"completed": passed and not stats["tool_failed"] and not stats["capped"],
                    "model_turns": None, "retained_model_turns": prefix.decisions, "native_cut": True,
                    "native_cut_tool": prefix.divergent_tool, "native_cut_index": prefix.divergent_call_index,
                    "validated_prefix_tools": prefix.calls, "clipped_receipts_kept": prefix.clipped_receipts_kept,
                    "tool_calls": stats["tool_calls"] + prefix.calls, "capped": stats["capped"]}
        if wait_workspace := event.get("wait_workspace"):
            wait_workspace()
        with spawn_timing(event.get("timing"), executable):
            proc = subprocess.run((
                executable, "exec", "--ignore-user-config", "--ephemeral", "--skip-git-repo-check",
                "--sandbox", "read-only", "--json", "--color", "never", "-C", event.get("harness_cwd", directory),
                "--disable", "shell_tool", "--disable", "unified_exec", "--disable", "multi_agent",
                "--disable", "apps", "--disable", "skill_search", "--enable", "skip_host_skill_discovery",
                "-c", "approval_policy=\"never\"", "-c", "web_search=\"disabled\"",
                "-c", mcp, *provider, "-m", event["model"], "-c",
                "model_reasoning_effort=" + json.dumps(event["effort"]), "-",
            ), input=event.get("instructions", INSTRUCTIONS)
                + "\n\n" + event["prompt"],
                capture_output=True, text=True, timeout=min(600, event.get("timeout_s") or 600), env=environment)
    events = []
    for line in proc.stdout.splitlines():
        try:
            events.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    usage = next((record["usage"] for record in reversed(events) if record.get("type") == "turn.completed"), None)
    return {"completed": proc.returncode == 0 and usage is not None and bool(stats["tool_calls"])
                        and not stats["tool_failed"], "model_turns": None,
            "reported_usage": usage, "harness_duration_s": perf_counter() - began, "stop": proc.returncode,
            "stop_events": [item["type"] for item in events if item.get("type") in ("error", "turn.failed")],
            "stop_reason": next((str(item.get("message", ""))[:300] for item in events
                                 if item.get("type") == "error"), None),
            "tool_calls": stats["tool_calls"], "capped": stats["capped"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stdio")
    parser.add_argument("--catalog")
    args = parser.parse_args()
    if args.stdio:
        stdio(args.stdio, args.catalog)
        return
    parser.error("The client bridge requires --stdio")


if __name__ == "__main__":
    main()
