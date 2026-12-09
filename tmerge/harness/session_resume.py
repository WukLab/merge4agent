"""Select a Claude Code transcript cut without editing the saved session."""

from contextlib import contextmanager
from dataclasses import dataclass
import json
import os
from pathlib import Path
from shutil import rmtree
from uuid import UUID

from tmerge.runtime.replay import response_json


@dataclass(frozen=True)
class ClaudeCut:
    session: str
    assistant: str
    message: dict
    retained_turns: int


@contextmanager
def private_claude_project(cwd: str):
    """Create and retire the project bucket for a unique workspace cwd."""
    from claude_agent_sdk import project_key_for_directory

    config = Path(os.environ.get("CLAUDE_CONFIG_DIR") or Path.home() / ".claude")
    project = config / "projects" / project_key_for_directory(cwd)
    project.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    project.mkdir(mode=0o700)
    try:
        yield project
    finally:
        rmtree(project)


def seed_claude_identity(state: Path) -> None:
    """Keep Claude's identity context when moving only the session storage."""
    directory = os.environ.get("CLAUDE_CONFIG_DIR")
    source = (Path(directory) if directory else Path.home()) / ".claude.json"
    try:
        config = json.loads(source.read_text())
    except (OSError, ValueError):
        return
    identity = {}
    if isinstance(config.get("userID"), str):
        identity["userID"] = config["userID"]
    account = config.get("oauthAccount")
    if isinstance(account, dict):
        identity["oauthAccount"] = {key: account[key] for key in ("accountUuid", "emailAddress")
                                    if isinstance(account.get(key), str)}
    (state / ".claude.json").write_text(json.dumps(identity))


def claude_cut(state: Path | None, cut: dict, *, project: Path | None = None) -> ClaudeCut | None:
    """Preserve the decision that issued one tool and replace its result."""
    try:
        session = str(UUID(cut["session_id"]))
        if project is not None:
            transcript = project / f"{session}.jsonl"
        elif state is not None:
            transcript, = (state / "projects").glob(f"*/{session}.jsonl")
        else:
            return None
        with transcript.open() as file:
            entries = [json.loads(line) for line in file]
        assistants, results = {}, []
        turns = set()
        for entry in entries:
            message = entry.get("message", {})
            content = message.get("content")
            if not isinstance(content, list):
                continue
            if entry.get("type") == "assistant":
                if message.get("id") and message.get("model") != "<synthetic>":
                    turns.add(message["id"])
                for part in content:
                    if part.get("type") == "tool_use":
                        assistants[part["id"]] = entry, part, len(turns)
            elif entry.get("type") == "user":
                results.extend((entry, part) for part in content if part.get("type") == "tool_result")
        index = cut["call_index"]
        if index < 0:
            return None
        entry, result = results[index]
        origin, tool, retained_turns = assistants[result["tool_use_id"]]
        if not tool["name"].startswith("mcp__workspace__") or entry["parentUuid"] != origin["uuid"]:
            return None
        turn = origin["message"]["id"]
        if sum(assistant["message"]["id"] == turn for assistant, _, _ in assistants.values()) != 1:
            return None
        part, = result["content"]
        if (len(entry["message"]["content"]) != 1 or result.get("is_error")
                or part["type"] != "text" or response_json(json.loads(part["text"])) != response_json(cut["expected"])):
            return None
        message = {"role": "user", "content": [
            {**result, "content": [{**part, "text": json.dumps(cut["observation"], sort_keys=True)}]},
        ]}
        return ClaudeCut(session, origin["uuid"], message, retained_turns)
    except (OSError, IndexError, KeyError, TypeError, ValueError, AttributeError):
        return None
