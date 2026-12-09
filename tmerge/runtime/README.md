# Workspace Runtime

The runtime owns workspace versions, runs branches on forks, and publishes validated results.

| Area | Module | Role |
| --- | --- | --- |
| Versions and publication | `__init__.py` | Marks the runtime package. |
| Versions and publication | `replay.py` | Owns the head and publication slot and validates private traces. |
| Versions and publication | `merge_order.py` | Orders optional application-supplied staging rules for the authority. |
| Versions and publication | `rules.py` | Defines staging rules and actions a workspace can safely apply. |
| Versions and publication | `publication_feed.py` | Delivers committed version updates to observers. |
| Versions and publication | `access_log.py` | Records what a branch's tools touched. |
| Versions and publication | `footprints.py` | Tracks observed reads and writes and checks whether drafts are compatible. |
| Versions and publication | `write_evidence.py` | Checks the evidence an adapter supplies for a recorded mutation. |
| Scheduling and replay | `branches.py` | Runs drafts, schedules replay and restarts failed branches. |
| Scheduling and replay | `invalidation.py` | Finds active branches whose reads conflict with a publication. |
| Scheduling and replay | `publication_order.py` | Estimates whether trying another publication order can save time. |
| Scheduling and replay | `inference_handoff.py` | Holds answered model replies and matches an exact prefix. |
| Scheduling and replay | `model_calls.py` | Sends new requests and reuses unchanged replies during replay. |
| Scheduling and replay | `model_request.py` | Rebuilds provider requests and their matching keys. |
| Scheduling and replay | `model_schema.py` | Describes typed tool inputs in requests. |
| Scheduling and replay | `observations.py` | Checks that a tool view has settled before comparing it. |
| Scheduling and replay | `observation_recapture.py` | Repeats an eligible capture and keeps exact request matching. |
| Scheduling and replay | `demo.py` | Runs two scripted model branches on process forks. |
| Forks and checkpoints | `backends.py` | Implements the process-fork and TClone backends. |
| Forks and checkpoints | `pool.py` | Keeps private forks ready and manages their lifetimes. |
| Forks and checkpoints | `replay_storage.py` | Chooses a private or in-place workspace for replay. |
| Forks and checkpoints | `workspace_storage.py` | Describes storage operations for a workspace and its checkpoints. |
| Forks and checkpoints | `worker.py` | Serves calls in a forkable local process. |
| Forks and checkpoints | `resident.py` | Runs a resident request server in a workspace. |
| Forks and checkpoints | `contained_services.py` | Supervises services within a workspace and checks their readiness. |
| Forks and checkpoints | `socket_inventory.py` | Checks for socket state that must be handled before forking. |
| Forks and checkpoints | `socket_listener.py` | Serves a socket and waits for accepted work when it closes. |
| Forks and checkpoints | `unix_diag.py` | Reads Linux UNIX socket metadata for workspace checks. |
| Forks and checkpoints | `lifecycle.py` | Provides shared contexts around operations that can wait. |
| Effects | `effect_broker.py` | Records external reads and holds writes until publication or a barrier. |
| Effects | `effect_journal.py` | Saves publication and delivery status for recovery. |
| Effects | `smtp_outbox.py` | Sends published mail through an SMTP endpoint. |
| Effects | `tclone_effects.py` | Connects native checkpoints to durable effect processing. |
| Effects | `_smtp_fixture.py` | Supplies a local SMTP receiver for tests. |
| People | `tool_sessions.py` | Exposes the same publication and tool calls to people and clients. |
| Tests | `test_effect_broker.py` | Checks when external effects become visible. |
| Tests | `test_effect_journal.py` | Checks recovery after interrupted publication and delivery. |
| Tests | `test_inference_handoff.py` | Checks exact matching and cancellation of model calls. |
| Tests | `test_model_schema.py` | Checks request schema identity. |
| Tests | `test_observation_recapture.py` | Checks capture eligibility and exact reuse. |
| Tests | `test_replay.py` | Checks publication, validation and rollback. |
| Tests | `test_resident.py` | Checks the worker request server. |
| Tests | `test_runtime.py` | Checks native fork requests and isolation. |
| Tests | `test_smtp_outbox.py` | Checks local mail delivery and failure handling. |
| Tests | `test_socket_inventory.py` | Checks socket inventories before a fork. |
| Tests | `test_socket_listener.py` | Checks shutdown while a tool call is still active. |

## Entry Points
`ReplayCoordinator` offers the versioned workspace API. `run_branches`
runs the workspace scheduler. `ForkBackend` and `TCloneBackend` supply
private copies. `ToolSessionClient` sends application calls and edits.

## How It Fits
The [harness bridges](../harness/README.md) route calls into this runtime.
