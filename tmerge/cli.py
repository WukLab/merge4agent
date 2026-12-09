"""Command line for scripted and commercial client runs."""

import argparse
import asyncio
from contextlib import ExitStack, closing
from dataclasses import dataclass
from math import isfinite
import os
from pathlib import Path
from shlex import split
import shutil
import sys
from uuid import uuid4

from tmerge.harness.reply_gateway import add_policy_arguments, make_run


@dataclass(frozen=True)
class Branch:
    name: str
    prompt: str


def add_workspace_arguments(parser):
    parser.add_argument("--harness", choices=("claude-code", "codex-cli"), required=True)
    parser.add_argument("--image", required=True, help="TClone image containing the workspace in /app")
    parser.add_argument("--podman", default="./os4agent/podman-tfork.sh")
    parser.add_argument("--prompt", action="append", required=True, help="Branch instruction. Repeat for more branches.")
    parser.add_argument("--output", type=Path, required=True, help="New directory for the committed workspace")
    parser.add_argument("--model")
    parser.add_argument("--turn-limit", type=int, default=12)
    parser.add_argument("--output-tokens", type=int, default=4096, help="Output limit per model call")
    parser.add_argument("--person", action="store_true", help="Open a workspace shell for a person in this terminal")


def tool_driver(args):
    """Run the tool side of the existing client relay."""

    from tmerge.adapters.shell import ShellWorkspace
    from tmerge.harness.claude_code import RemoteClaude
    from tmerge.harness.human_session import run_person
    from tmerge.harness.orchestration import replay
    from tmerge.runtime.backends import TCloneBackend

    remote = RemoteClaude()
    tasks = [Branch(f"branch-{i}", prompt) for i, prompt in enumerate(args.prompt, 1)]
    if args.person:
        tasks.append(Branch("person", ""))
    online = len(tasks) == 2 and not args.person
    codex = args.harness == "codex-cli"
    model = args.model or ("gpt-5.4" if codex else "sonnet")
    run_id = uuid4().hex

    def run(task, invoke, cut=None, *, stage="draft"):
        if task.name == "person":
            return run_person(invoke, restart=stage != "draft")
        scope = {
            "run_id": run_id,
            "save_resume_session": True,
            "resume_cut": cut,
            "response_cap": args.output_tokens,
        }
        if online and stage in ("draft", "handoff", "recovery-native"):
            scope["handoff_stage"] = "draft" if stage == "draft" else "handoff"
            if codex:
                scope["codex_native_resume"] = True
                scope["codex_full_receipts"] = True
        if stage == "recovery-native":
            scope["recover_incomplete_draft"] = True
        return remote.run(task, invoke, model, "medium", args.turn_limit, scope=scope)

    with ExitStack() as resources:
        backend = resources.enter_context(closing(TCloneBackend(tuple(split(args.podman)), args.image)))
        workspace = ShellWorkspace(backend)
        source = workspace.start()
        head, details = replay(
            workspace, source, run, tasks, resources,
            resume=lambda task, invoke, cut: run(task, invoke, cut, stage="retry"),
            retry_run=lambda task, invoke: run(task, invoke, stage="retry"),
            handoff=(lambda task, invoke: run(task, invoke, stage="handoff")) if online else None,
            handoff_fallback=(lambda task, invoke: run(task, invoke, stage="handoff-fresh")) if online and codex else None,
            recover_native=(lambda task, invoke: run(task, invoke, stage="recovery-native")) if online and codex else None,
            defer_handoff=online and codex, read_handoff=online, overlap_startup=online,
        )
        args.output.mkdir()
        backend.copy_from(head, "/app/.", args.output)
    remote.channel.send({"event": "run-result", "run_id": run_id, "success": True,
                         "output": str(args.output),
                         "branches": {branch: data.get("reused_model_turns") or data.get("reused_model_calls") or 0
                                      for branch, data in details["actors"].items()}})


def run_clients(args, parser):
    if min(args.turn_limit, args.output_tokens) <= 0 or any(not prompt.strip() for prompt in args.prompt):
        parser.error("Each branch needs an instruction and the limits must be positive")
    if args.max_usd is not None and (not isfinite(args.max_usd) or args.max_usd <= 0 or args.replay is not None):
        parser.error("--max-usd must be positive and applies only to live runs")
    if args.output.exists():
        parser.error("Choose a new output directory")
    if args.check:
        person = " and one person" if args.person else ""
        count = len(args.prompt)
        unit = "branch" if count == 1 else "branches"
        print(f"Ready for {count} {unit} using {args.harness}{person}.")
        return

    from tmerge.harness.claude_code import relay, run_claude
    from tmerge.harness.codex_cli import run_codex

    claude = args.harness == "claude-code"
    binary = shutil.which(args.client or ("claude" if claude else "codex"))
    if not binary:
        parser.error("Install the selected client or provide --client")
    key_name = "ANTHROPIC_API_KEY" if claude else "OPENAI_API_KEY"
    if args.replay is None and not os.environ.get(key_name):
        parser.error(f"Set {key_name} in the environment")
    gateway = make_run(parser, args)
    command = [sys.executable, "-m", "tmerge.cli", "_tool-driver", "--harness", args.harness,
               "--image", args.image, "--podman", args.podman, "--output", str(args.output),
               "--turn-limit", str(args.turn_limit), "--output-tokens", str(args.output_tokens)]
    if args.person:
        if not sys.stdin.isatty():
            parser.error("--person needs an interactive terminal")
        command.append("--person")
    if args.model is not None:
        command += ["--model", args.model]
    for prompt in args.prompt:
        command += ["--prompt", prompt]

    def execute(event, invoke):
        if claude:
            return asyncio.run(run_claude(binary, event, invoke))
        return run_codex(binary, event, invoke)

    cwd = gateway.store.root / "client-workspace" if gateway.store is not None else None
    if cwd is not None:
        if args.record is not None:
            cwd.mkdir(mode=0o700, exist_ok=True)
        elif not cwd.is_dir():
            cwd = None
    relay(command, execute, run_policy=gateway, recorded_cwd=str(cwd) if cwd else None,
          upstream="https://api.anthropic.com" if claude else "https://api.openai.com",
          credential=lambda: os.environ.get(key_name))


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if argv and argv[0] == "_tool-driver":
        driver = argparse.ArgumentParser()
        add_workspace_arguments(driver)
        return tool_driver(driver.parse_args(argv[1:]))
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("demo", help="Run two scripted branches using process forks")
    sub.add_parser("human-demo", help="Run a scripted branch alongside one human edit")
    run = sub.add_parser("run", help="Run agent branches through a commercial client")
    add_workspace_arguments(run)
    add_policy_arguments(run)
    run.add_argument("--client", help="Path to the installed client executable")
    run.add_argument("--check", action="store_true", help="Check the launch arguments without starting tools or inference")
    args = parser.parse_args(argv)
    if args.command == "demo":
        from tmerge.runtime.demo import run_demo, trace

        print("\n".join(trace(run_demo())))
    elif args.command == "human-demo":
        from tmerge.harness.human_session import run_demo

        print("\n".join(run_demo()))
    elif args.command == "run":
        run_clients(args, run)


if __name__ == "__main__":
    main()
