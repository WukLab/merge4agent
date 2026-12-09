# Examples

Run these from the repository root after installing TMerge. The scripted
examples need no API key. The Claude Code example needs a Linux TClone
workspace and provider access for live calls.

| File | Role |
| --- | --- |
| `offline.sh` | Runs two scripted branches and shows an exact reply reused after a publication. |
| `person.sh` | Shows a person publishing an edit while an agent works. |
| `claude.sh` | Launches two Claude Code branches using the shell workspace. |
| `json_workspace.py` | Implements a small adapter and shows validation rejecting an old read. |
| `Containerfile` | Builds the shell workspace image with the command worker. |
| `greeting.txt` | Supplies the shell workspace with a file to read and edit. |

## Entry Points

```sh
sh examples/offline.sh
sh examples/person.sh
python3 -m examples.json_workspace
sh examples/claude.sh --check
```

## How It Fits

The first two examples use process forks and the same publication
checks as the runtime. The JSON example uses file copies and demonstrates
the smallest adapter interface. The Claude Code launch check verifies
the selected arguments without starting tools or making model calls.
Follow the [Linux setup](../README.md#run-claude-code-or-codex-cli-branches)
before running that example with a provider.
