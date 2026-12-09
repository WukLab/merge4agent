# Architecture

TMerge runs branches on private forks of a live workspace. A publication
authority owns the latest committed version and decides when a branch can
become visible. The application supplies a tool interface and a way to fork.

![The tool server and model gateway connect private workspace forks to the publication authority.](architecture.png)

1. Each branch runs on its own fork of the workspace.
2. The tool server and model gateway record every tool call and model request.
3. The publication authority receives a finished branch's trace.
4. It replays the trace on the head and publishes the result.

The diagram includes desktop workspaces. The live adapter shipped here
provides a shell. Desktop applications can use the same design through
their own [adapters](adapters.md).

## Validated Replay and Reply Reuse

A draft contains its ordered tool calls and their replies. A draft based on
the current head can publish its own fork. If the head has advanced,
TMerge runs the recorded tools on that version and compares the responses.
The replay rebuilds each model request. It keeps the old reply only when
the request matches. A changed request needs a model call from that point.
[Replay](../tmerge/runtime/replay.py) and [model calls](../tmerge/runtime/model_calls.py)
implement these checks.

## Unmodified Harnesses

Claude Code and Codex CLI see the workspace through the MCP tool server.
Model requests pass through a local gateway. Claude Code can fast-forward
by sending the same requests and receiving its original replies from the
gateway. Codex CLI can resume from its own transcript when validated
receipts lead to the first changed tool result. The continuation receives
that result through the client's native session interface. The authority
validates publication through either route.
See the [Claude bridge](../tmerge/harness/claude_code.py),
[Codex resume](../tmerge/harness/codex_resume.py), and
[request matching](../tmerge/harness/reply_gateway.py).

## When Replay Starts

The authority checks a stale draft at publication. The workspace scheduler
can start earlier when an observed committed write changes a read already
made by an active draft. With two branches it can also try another
publication order if the measured progress and conflict support it. A
candidate still needs to validate before it can publish. The commercial
bridges use online handoff for two agent branches and check completed
drafts in larger runs and runs with a person.
See [branch scheduling](../tmerge/runtime/branches.py),
[early invalidation](../tmerge/runtime/invalidation.py), and
[commercial orchestration](../tmerge/harness/orchestration.py).

## Forks, Checkpoints, and Publication

The authority advances the head under a single publication slot. The
workspace scheduler can keep a warm fork ready, run replay on the
promoted workspace when it has exclusive use, and checkpoint it lazily
before the first mutation. Compatible drafts can publish together when
their certified footprints allow it. A backend and adapter determine
which shortcuts are safe. The shell adapter uses TClone for private
forks. Its commercial path validates by replaying tool calls.
See [the authority](../tmerge/runtime/replay.py),
[the fork pool](../tmerge/runtime/pool.py), and
[storage choice](../tmerge/runtime/replay_storage.py).

## People and External Effects

A person's edits and agent actions can use the same authority. The
[interactive shell](../tmerge/harness/human_session.py) publishes a person's
commands from their fork and asks for new input if their reads have changed.
The [effect broker](../tmerge/runtime/effect_broker.py) records external
reads and holds declared output-only writes in an outbox. A write whose
response is needed by later model calls goes through a publication barrier.
The application configures these effects through its adapter.

## Failure Handling

A failed draft leaves the head intact. The workspace scheduler can restart
on a new fork and reuse answered requests that match, then restart from
scratch if the same failure recurs. An in-place replay restores the last
committed checkpoint on failure. An uncertain restore stops publication.
The [effect journal](../tmerge/runtime/effect_journal.py) supports
recovery by publication ID and records deliveries whose outcome is
uncertain. Those deliveries need reconciliation with the receiver.
See [restart and rollback](../tmerge/runtime/branches.py) and
[publication recovery](../tmerge/runtime/replay.py).
