# Client and Human Sessions

These modules attach unmodified clients and a person's terminal to
workspace tools. They also manage provider requests, reply reuse and
optional offline recordings.

| Module | Role |
| --- | --- |
| `__init__.py` | Marks the client package. |
| `claude_code.py` | Starts Claude Code through the SDK and relays tool calls to the workspace. |
| `codex_cli.py` | Starts Codex CLI and exposes the workspace catalog over MCP. |
| `codex_resume.py` | Validates saved tool results and resumes the native session with the corrected result. |
| `draft_replies.py` | Holds private draft replies and validated prefix data for handoff. |
| `human.py` | Manages early replay as a person's committed edits arrive. |
| `human_session.py` | Reads commands from a person's terminal and submits them as workspace calls. |
| `orchestration.py` | Runs private client branches and publishes their validated changes. |
| `protocol.py` | Defines the signal for a continuation the runtime no longer needs. |
| `recordings.py` | Reads and writes the private request and response database. |
| `reply_cache.py` | Builds request identities and shares the stream of a matching live call. |
| `reply_gateway.py` | Serves requests, reuses replies, and forwards permitted live calls. |
| `session_resume.py` | Finds a Claude Code transcript cut and builds its corrected result. |
| `spend_limit.py` | Reserves and settles costs when a run uses an optional limit. |
| `test_claude_code.py` | Checks relay isolation, continuation and recovery with local clients. |
| `test_codex_resume.py` | Checks transcript validation and injection with scripted sessions. |
| `test_recordings.py` | Checks request identity, old recordings, and offline misses. |
| `test_reply_cache.py` | Checks provider stream sharing and recorded delivery. |
| `test_reply_invariants.py` | Checks timing guarantees on streamed replies. |
| `test_transport_cap.py` | Checks overlapping reservations and provider usage accounting. |

## Entry Points

Use the installed `tmerge run` command for a shell workspace.
`orchestration.replay` connects a client to a publication authority.
`reply_gateway.record_harness` scopes a gateway to one client session.

## How It Fits

The bridge forwards operations to a private workspace. The
[runtime](../runtime/README.md) validates those operations against the
head and publishes the result. Credentials are supplied through the
launch environment and are excluded from recordings.
