# TMerge Python Package

This package exposes the command line and the workspace interfaces. It
can run with a scripted model or attach a client through a local model
gateway.

| Module | Role |
| --- | --- |
| `__init__.py` | Marks the importable package. |
| `cli.py` | Validates run arguments and starts the tool driver and client relay. |
| `gateway.py` | Defines publication status, errors, and the versioned workspace interface. |
| `test_cli.py` | Checks launch arguments and the human tool session. |
| `test_json_example.py` | Checks that an example adapter rejects a stale read and publishes a corrected result. |

## Entry Points

- `tmerge.cli.main` is the installed `tmerge` command.
- `tmerge.runtime.replay.ReplayCoordinator` gives an adapter a publication authority.
- `tmerge.runtime.tool_sessions.ToolSessionClient` opens tool sessions from a caller.

## How It Fits

The [runtime](runtime/README.md) controls which changes become visible.
The [harness bridges](harness/README.md) relay a client's calls to an
[adapter](adapters/README.md), which owns the application operations.
The [architecture guide](../docs/architecture.md) follows a call through
all three pieces.
