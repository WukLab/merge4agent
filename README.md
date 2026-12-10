<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/logo-dark.svg">
    <img src="docs/logo.svg" alt="" width="64" height="64" align="absmiddle">
  </picture>
  TMerge
</h1>

<p align="center"><b>Serializable execution for concurrent AI agents, at parallel speed.</b></p>

<p align="center">
TMerge lets several AI agents, and people, work on one live workspace at the same time, with the result of
running them one at a time. Each branch drafts on a private fork. To merge a branch, TMerge re-runs its cheap
tool calls on the latest committed workspace and reuses every recorded model reply whose input is unchanged,
calling the model again only where the input changed.
</p>

<p align="center">
It works with unmodified Claude Code and Codex CLI clients and with people editing alongside agents. In the
paper's evaluation on 40 task groups from OSWorld, WebArena, WorkBench, AppWorld and TerminalBench, TMerge is
32% faster than serial execution and up to 61% faster than existing approaches, and succeeds as often as
serial execution.
</p>

<p align="center">
  <a href="LICENSE"><img alt="License: Apache 2.0" src="https://img.shields.io/badge/License-Apache_2.0-blue"></a>
  <img alt="Status: alpha" src="https://img.shields.io/badge/status-alpha-orange">
  <img alt="Python 3.11+" src="https://img.shields.io/badge/python-3.11%2B-blue">
  <img alt="Platform: macOS and Linux" src="https://img.shields.io/badge/platform-macOS_%7C_Linux-lightgrey">
</p>

<p align="center">
  <a href="https://arxiv.org/abs/2612.14219"><b>📄 Paper</b></a> ·
  <a href="https://mlsys.wuklab.io/posts/tmerge/">Blog post</a> ·
  <a href="docs/architecture.md">Architecture</a> ·
  <a href="https://mlsys.wuklab.io/posts/tclone/">TClone</a>
</p>

## The Problem

Two Claude Code agents can edit the same repository at once. One might rename a setting while the other reads the old name and writes a new test for it. Sharing the workspace exposes partial edits, and locking it makes one agent wait while the other calls a model. Merging final files can overlook an old read even when there is no conflict in the files themselves.

## The Idea

Each branch drafts on a private fork. To merge, TMerge re-runs the branch's tool calls on the latest workspace. It reuses each model reply whose request is unchanged and calls the model again from the first changed request. Replaying tool calls is often faster and cheaper than asking the model to do the whole job again.

![Two private forks start at version 0. One publishes version 1, and the other replays on it to publish version 2.](docs/workspace-flow.svg)

## How It Works

![TMerge architecture, from workspace forks through tool and model recording to publication.](docs/architecture.png)

1. Each branch runs on its own fork of the workspace.
2. The tool server and model gateway record every tool call and model request.
3. The publication authority receives a finished branch's trace.
4. It replays the trace on the head and publishes the result.

See the [architecture guide](docs/architecture.md), the [paper](https://arxiv.org/abs/2612.14219) and the [blog post](https://mlsys.wuklab.io/posts/tmerge/).

## Concepts

| Term | Meaning |
| --- | --- |
| Workspace | The running application and files that its tools can work on. |
| Head | The latest committed version of the workspace. |
| Branch | One agent's or person's work on a private fork. |
| Draft | A branch's current state, with the calls and replies that produced it. |
| Replay | Re-running tool calls against the head and checking each response. |
| Publish | Making a checked result the new head. |
| Outbox | A queue for external writes that can wait until publication. |

## Features

- Validated replay with exact model-reply reuse.
- Early invalidation when a committed write changes a branch's read.
- Alternate publication orders when the scheduler has evidence that another order can finish sooner.
- Warm forks, group commit for certified compatible drafts, and in-place replay with lazy checkpoints in the workspace scheduler.
- Human and agent branches on the same authority.
- An outbox and journal for applications with declared external effects.
- Unmodified Claude Code and Codex CLI clients through the tool server and model gateway.

## What's Supported

| Area | Included |
| --- | --- |
| Harnesses | Claude Code and Codex CLI. The bridges target Claude Code 2.1.337 and Codex CLI 0.169.0-alpha.11.1. Release tests use scripted client fixtures. |
| Fork backends | Process forks for the demos on macOS and Linux. TClone for live shell workspaces on Linux. |
| Applications | A shell workspace at `/app` in a container. Desktop applications need an [adapter](docs/adapters.md). |

Python 3.11 or newer is required.

## Quick Start

This demo runs two scripted branches. It needs neither a model key nor TClone.

```sh
git clone https://github.com/WukLab/merge4agent.git
cd merge4agent
python3 -m venv .venv
. .venv/bin/activate
python3 -m pip install -e .
sh examples/offline.sh
```

Expected output:

```text
Branch A forks version 0.
Branch B forks version 0.
Branch A adds 1 and publishes version 1.
Branch B's draft is stale.
Branch B replays on version 1.
Branch B reuses its opening model reply.
Branch B calls the model again after reading 1 instead of 0.
Branch B adds 2 and publishes version 2.
The counter is 3.
```

## Run Claude Code or Codex CLI Branches

Start from the checkout above on an Ubuntu x86-64 machine with root access and a Btrfs-backed Podman store.

1. Initialize the submodule and build TClone. Prepare the kernel, kernel settings, and Btrfs storage as described in the [pinned TClone setup](os4agent/README.md). Then build the tools in order.

   ```sh
   git submodule update --init --recursive
   sudo apt install podman
   (
     cd os4agent
     sudo ./criu/build.sh
     sudo ./crun/build.sh
     sudo ./conmon/build.sh
     sudo ./podman/build.sh
   )
   sudo ./os4agent/podman-tfork.sh info
   ```

2. Build the shell image in the same Podman store that the run will use. Run this from the repository root.

   ```sh
   sudo ./os4agent/podman-tfork.sh build \
     -t localhost/tmerge-shell \
     -f examples/Containerfile .
   ```

3. Install the client you want. On a machine with Node.js and npm, choose one of these commands. The Claude Code bridge also needs a Python package.

   **Claude Code**

   ```sh
   npm install --global @anthropic-ai/claude-code@2.1.337
   python3 -m pip install -e '.[claude]'
   claude --version
   ```

   **Codex CLI**

   ```sh
   npm install --global @openai/codex@0.169.0-alpha.11.1
   codex --version
   ```

4. In a Bash login shell, read and export the key for the client you chose. Input stays hidden and the value stays out of shell history.

   **Claude Code**

   ```bash
   read -rsp 'Anthropic API key: ' ANTHROPIC_API_KEY
   printf '\n'
   export ANTHROPIC_API_KEY
   ```

   **Codex CLI**

   ```bash
   read -rsp 'OpenAI API key: ' OPENAI_API_KEY
   printf '\n'
   export OPENAI_API_KEY
   ```

5. Run two branches. Use a new output directory each time. The examples use the same TClone wrapper as the image build. The wrapper runs with sudo while the client and gateway run as you.

   **Claude Code**

   ```sh
   tmerge run --harness claude-code --image localhost/tmerge-shell \
     --podman 'sudo -n ./os4agent/podman-tfork.sh' \
     --prompt 'Append Hello from TMerge to greeting.txt.' \
     --prompt 'Read greeting.txt and write a short summary to summary.txt.' \
     --output out-claude
   ```

   **Codex CLI**

   ```sh
   tmerge run --harness codex-cli --image localhost/tmerge-shell \
     --podman 'sudo -n ./os4agent/podman-tfork.sh' \
     --prompt 'Append Hello from TMerge to greeting.txt.' \
     --prompt 'Read greeting.txt and write a short summary to summary.txt.' \
     --output out-codex
   ```

The terminal prints a `run-result` record with the output directory and a reuse count for each branch. The output directory contains the files from the committed workspace. The `model-io-summary` separates draft replies reused during handoff, recorded replies served offline, and live model calls. Native session continuations can retain earlier turns without sending those calls to the gateway again.

Live model calls are the default. Add `--record DIR` to save requests and replies in a private directory. To replay, use the same client, arguments and workspace image, set a fresh `--output`, and replace `--record DIR` with `--replay DIR`. Keep the directory in its original location so the client sees the same working directory. If the client sends a request absent from the recording, TMerge stops offline. Recordings can contain prompts and tool results. Keep them private.

Use `--max-usd N` to enable a spend limit. TMerge checks the next request's conservative cost together with calls already in flight. It stops before sending a request it cannot cover.

## Work Alongside an Agent

Add `--person` to a client run from an interactive terminal. Type shell commands to work on your fork. Enter `.publish` to submit your changes or `.quit` to cancel the run. If your publication changes an earlier agent read, TMerge rejects the stale result and replays against the new version. If your own read goes stale, TMerge shows you the latest workspace and asks you to enter your commands again.

Try it with scripted input and no provider:

```sh
sh examples/person.sh
```

Expected output:

```text
The agent forks version 0.
The agent reads 0 and drafts an increment.
The person forks version 0.
The person adds 10 and publishes version 1.
The agent's draft is stale.
The agent replays on version 1 and reuses its opening model reply.
The agent calls the model again after reading 10 instead of 0.
The agent adds 1 and publishes version 2.
The counter is 11.
```

## Configuration

| Flag or variable | Default | Use |
| --- | --- | --- |
| `--harness` | Required | `claude-code` or `codex-cli`. |
| `--image` | Required | Container image with a workspace and tool worker. |
| `--prompt` | Required | Branch instruction. Repeat to start more branches. |
| `--output` | Required | New directory for the committed files. |
| `--podman` | `./os4agent/podman-tfork.sh` | TClone wrapper command. |
| `--client` | `claude` or `codex` on `PATH` | Path to the selected executable. |
| `--model` | `sonnet` or `gpt-5.4` | Model for the selected client. |
| `--turn-limit` | 12 | Limit client turns and shell tool calls. |
| `--output-tokens` | 4096 | Maximum output tokens per model call. |
| `--record DIR` | Off | Save live traffic for replay. |
| `--replay DIR` | Off | Run offline using a saved recording. |
| `--max-usd N` | Off | Enable the per-run spend limit. |
| `--person` | Off | Give a person a shell on a private fork. |
| `--check` | Off | Check arguments without starting a client or container. |
| `-h`, `--help` | Off | Show command help. |
| `ANTHROPIC_API_KEY` | Unset | Key for live Claude Code model calls. |
| `OPENAI_API_KEY` | Unset | Key for live Codex CLI model calls. |
| `PATH` | Inherited | Used to find the client and wrapper commands. |
| `CLAUDE_CONFIG_DIR` | Unset | Read the existing Claude client identity if configured. Session files use temporary storage. |

## Troubleshooting

- **Submodule files differ on macOS.** The TClone tree has paths that differ only by letter case. Use Linux or a case-sensitive macOS volume for a checkout of that tree. The offline demos work with a checkout of TMerge alone.
- **Client missing.** Install the client, confirm its version, or pass the executable with `--client`.
- **Key missing.** Set the correct environment variable in the shell that starts TMerge. An offline replay needs neither key.
- **Image missing.** Run the image build with the same wrapper and privileges as the client run. Root and user Podman stores have separate images.
- **Optional Claude package fails to build on macOS.** A dependency may need OpenSSL when a wheel is unavailable. Point `OPENSSL_DIR` at your installed OpenSSL and retry the Python install.

## Limitations and Status

TMerge is a research prototype. The shell workspace is the only included live application adapter. The release verifies both client launch arguments and exercises the bridges with scripted fixtures. Native execution requires a Linux TClone installation and access to the selected provider.

With Claude Code or Codex CLI, TMerge starts a stale branch's replay early only when two agent branches run. With more branches, or with a person, it validates and replays a branch after it finishes. The local workspace scheduler supports early invalidation across more branches.

## Repository Layout

- [`tmerge/`](tmerge/README.md) has the command and package interfaces.
- [`tmerge/runtime/`](tmerge/runtime/README.md) has the scheduler, authority and fork backends.
- [`tmerge/harness/`](tmerge/harness/README.md) connects agents and people to tools and model calls.
- [`tmerge/adapters/`](tmerge/adapters/README.md) contains the shell adapter.
- [`examples/`](examples/README.md) has the demos and a runnable JSON adapter.
- [`docs/`](docs/architecture.md) describes the [design](docs/architecture.md) and [adapter interface](docs/adapters.md).

## Citation

```bibtex
@misc{tmerge2026,
  title  = {TMerge: Serializable Execution for Concurrent AI Agents at Parallel Speed},
  author = {Yiying Zhang and Yutong Huang},
  year   = {2026},
  eprint = {2612.14219},
  archivePrefix = {arXiv},
  url    = {https://arxiv.org/abs/2612.14219}
}
```

## License

[Apache-2.0](LICENSE).
