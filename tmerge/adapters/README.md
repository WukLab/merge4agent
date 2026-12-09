# Application Adapters

An adapter runs application operations on the private workspace owner
that the runtime supplies. The shipped adapter runs commands in a shell
workspace under TClone.

| Module | Role |
| --- | --- |
| `__init__.py` | Marks the adapter package. |
| `shell.py` | Creates, forks and checks the container that owns the shell workspace. |
| `shell_worker.py` | Runs one shell command inside the selected workspace and returns its result. |

## Entry Points

`ShellWorkspace.start` opens the workspace at `/app`.
`ShellWorkspace.fork` gives a branch an independent copy.
`ShellWorkspace.execute` runs a trace and stops when the first
response differs from the recorded response.

## How It Fits

The [client bridges](../harness/README.md) expose the adapter as a tool
server. The [runtime](../runtime/README.md) uses the same calls when it
validates a draft. Each shell call starts a new command process. Files
continue to live in the selected workspace.

The [adapter guide](../../docs/adapters.md) explains the interface and
walks through a local JSON application.
