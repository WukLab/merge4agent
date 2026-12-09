# Application Adapters

A workspace adapter exposes three operations to the publication authority.
It forks a stable workspace, runs tool calls, and checks that it is safe to
fork. These are the same operations during drafting and replay. Keep external
effects behind the broker and credentials out of tool output.

## A Runnable JSON Workspace

[The complete example](../examples/json_workspace.py) keeps a JSON object
in a file. The workspace owner is that file's path. A private fork is a
copy in a temporary directory. The adapter removes only its own temporary
files when the authority releases the fork.

From the repository root after installation, run:

```sh
python3 -m examples.json_workspace
```

Expected output:

```text
Replay detected a changed response at tool 1.
{"count": 7, "summary": 7}
```

The first branch changes the count. The second read the old count before
that change and used it to prepare a summary. Validation rejects the old
summary. The example replays the read on the current head, writes a fresh
summary and publishes again. [The test](../tmerge/test_json_example.py)
checks both the mismatch and the final state.

## The Adapter Boundary

- `require_quiescent(owner)` checks that the owner can be copied safely.
  The JSON example has no background writers. It closes each write and
  checks the file format before copying.
- `fork(owner)` is a context manager. It returns an independent owner
  that remains available until the context closes. A native application
  can use the [TClone backend](../tmerge/runtime/backends.py) here.
- `execute(owner, calls, expected=None)` runs the same tools in order on
  the supplied owner. The [trace runner](../tmerge/runtime/replay.py)
  compares complete JSON responses and stops at the first mismatch.
- A tool publishes a stable response for a successful call or raises
  `ToolRejected` for an invalid input. Expose its real argument types and
  any read-only annotations through the tool catalog. Treat tools with
  unknown effects as writes.

Use [tool sessions](../tmerge/runtime/tool_sessions.py) for application
operations. Supply a [publication authority](../tmerge/runtime/replay.py)
with the adapter callbacks. For external writes, declare endpoints in the
[effect broker](../tmerge/runtime/effect_broker.py) and choose the delivery
mode based on whether another model call needs the response. Test an old
read, a partial write, and a failed restore with local fixtures before
connecting a provider.
