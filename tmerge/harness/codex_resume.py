"""Opt-in native Codex handoff over the pinned app-server's local stdio API."""

from dataclasses import dataclass
import json
from queue import Empty, Queue
import re
import subprocess
from threading import Thread
from time import monotonic
from uuid import uuid4

from tmerge.runtime.lifecycle import mark, span
from tmerge.runtime.replay import ToolCall


class ResumeUnavailable(RuntimeError):
    """The native transcript has no faithfully representable cut."""


@dataclass(frozen=True)
class Prefix:
    items: list
    decisions: int
    calls: int
    divergent_tool: str | None = None
    divergent_call_index: int | None = None
    user_turns: int = 0
    clipped_receipts_kept: int = 0


def request_input(payload):
    body = json.loads(payload)
    items = body.get("input")
    if (not isinstance(items, list) or not items or not all(isinstance(item, dict) for item in items)
            or body.get("previous_response_id") is not None or body.get("conversation") is not None):
        raise ResumeUnavailable("Native resume requires a fully supplied transcript")
    return items


def task_start(items):
    if items[-1].get("type") != "message" or items[-1].get("role") != "user":
        raise ResumeUnavailable("No original user input at the transcript boundary")
    return len(items) - 1


def tool_name(name, catalog):
    if isinstance(name, str) and name in catalog:
        return name
    aliases = [key for key in catalog if key.replace("-", "_") == name]
    if len(aliases) == 1:
        return aliases[0]
    raise ResumeUnavailable("Unsupported or ambiguous workspace MCP tool")


def batch(items, catalog, shell_arguments=None):
    """Parse one response's calls and their recorded, serial MCP receipts."""
    calls = {}
    receipts = []
    # Codex may emit commentary or reasoning along with a group of calls.
    for index, item in enumerate(items):
        kind = item.get("type")
        if kind == "reasoning" or (kind == "message" and item.get("role") == "assistant"):
            continue
        call_id = item.get("call_id")
        if not isinstance(call_id, str) or not call_id:
            raise ResumeUnavailable("Unsupported native transcript item")
        if kind == "function_call" and item.get("namespace") == "mcp__workspace":
            if call_id in calls or receipts:
                raise ResumeUnavailable("Duplicate or interleaved native tool call")
            name = tool_name(item.get("name"), catalog)
            arguments = json.loads(item["arguments"])
            schema = catalog[name]["inputSchema"]
            if (not isinstance(arguments, dict) or
                    not set(schema.get("required", ())) <= arguments.keys() <= schema["properties"].keys()):
                raise ResumeUnavailable("The draft tool no longer matches the catalog")
            values = ((arguments,) if shell_arguments is None
                      else tuple(arguments[key] for key in shell_arguments[name]))
            calls[call_id] = ToolCall(name, values)
        elif kind == "function_call_output" and call_id in calls:
            output = item.get("output")
            if (not isinstance(output, list) or len(output) != 2
                    or any(not isinstance(part, dict) or part.get("type") != "input_text"
                           or not isinstance(part.get("text"), str) for part in output)
                    or not output[0]["text"].startswith("Wall time:")):
                raise ResumeUnavailable("Unexpected MCP output envelope")
            visible = output[1]["text"]
            try:
                json.loads(visible)
            except json.JSONDecodeError as error:
                if clipping(visible) is None:
                    raise ResumeUnavailable("MCP receipt is neither complete JSON nor recognized Codex clipping") from error
            receipts.append((index, calls.pop(call_id), item))
        else:
            raise ResumeUnavailable("Unsupported or unmatched native tool item")
    if calls or not receipts:
        raise ResumeUnavailable("A decision carries tool calls across request boundaries")
    return receipts


def clipping(text):
    markers = tuple(re.finditer(r"…[1-9][0-9]* tokens truncated…", text))
    if len(markers) == 1:
        marker, = markers
        if marker.start() and marker.end() < len(text):
            return text[:marker.start()], text[marker.end():]
    return None


def matches_receipt(visible, full, *, allow_clipped):
    if not allow_clipped and visible != full:
        return False
    # The full receipt must come from the original MCP dispatch, not a
    # reconstruction of the omitted middle from the new head.
    try:
        json.loads(full)
    except json.JSONDecodeError:
        return False
    if visible == full:
        return clipping(visible) is None
    slices = clipping(visible)
    if slices is None:
        return False
    start, end = slices
    return len(full) > len(start) + len(end) and full.startswith(start) and full.endswith(end)


def validated_prefix(next_request, catalog, invoke, *, shell_arguments=None, observed=None, allow_clipped=False):
    """Keep fully replayed groups, then substitute receipts for the divergent group.

    The caller supplies the published head's private child. It must abandon
    that child on refusal. The request stream and the tool witness both come
    from the same draft session.
    """
    first = next_request(0)
    if first is None:
        raise ResumeUnavailable("No draft request available")
    previous = request_input(first)
    offset = task_start(previous)
    user_turns = sum(item.get("role") == "user" for item in previous)
    decisions = calls = clipped_kept = 0
    while (following := next_request(decisions + 1)) is not None:
        items = request_input(following)
        if items[:len(previous)] != previous:
            raise ResumeUnavailable("The draft replaced its transcript context")
        delta = items[len(previous):]
        entries = batch(delta, catalog, shell_arguments=shell_arguments)
        if observed is not None:
            pending = list(entries)
            entries = []
            for ordinal in range(calls, calls + len(pending)):
                try:
                    original_call, original_result = observed(ordinal)
                except IndexError as error:
                    raise ResumeUnavailable("The transcript contains a receipt without a completed MCP dispatch") from error
                matches = [entry for entry in pending if entry[1] == original_call
                           and matches_receipt(entry[2]["output"][1]["text"], original_result,
                                               allow_clipped=allow_clipped)]
                if len(matches) != 1:
                    if any(clipping(entry[2]["output"][1]["text"]) for entry in pending):
                        raise ResumeUnavailable("Clipped receipt has no unambiguous full draft MCP witness")
                    raise ResumeUnavailable("Native receipt cannot be bound to its MCP dispatch")
                entry, = matches
                pending.remove(entry)
                entries.append((*entry, original_result))
        else:
            if any(clipping(receipt["output"][1]["text"]) for _, _, receipt in entries):
                raise ResumeUnavailable("Clipped receipt requires a full draft MCP witness")
            entries = [(*entry, entry[2]["output"][1]["text"]) for entry in entries]
        corrected = list(delta)
        changed = None
        changed_index = None
        for index, call, receipt, expected in entries:
            started = monotonic()
            actual = json.dumps(invoke(call), sort_keys=True)
            seconds = monotonic() - started
            if actual != expected and changed is None:
                changed = call.name
                changed_index = calls
            if clipping(receipt["output"][1]["text"]) and receipt["output"][1]["text"] != expected:
                if actual != expected:
                    raise ResumeUnavailable("Cannot render a changed clipped receipt")
                clipped_kept += 1
                calls += 1
                continue
            corrected[index] = {
                **receipt, "id": f"fco_{uuid4()}", "output": [
                    {"type": "input_text", "text": f"Wall time: {seconds:.4f} seconds\nOutput:"},
                    {"type": "input_text", "text": actual},
                ],
            }
            calls += 1
        decisions += 1
        if changed is not None:
            return Prefix([*previous[offset:], *corrected], decisions, calls, changed, changed_index, user_turns, clipped_kept)
        previous = items
    return Prefix(previous[offset:], decisions + 1, calls, user_turns=user_turns, clipped_receipts_kept=clipped_kept)


def native_wire_matches(items, prefix):
    if (not isinstance(items, list) or not all(isinstance(item, dict) for item in items)
            or len(items) < len(prefix.items)
            or sum(item.get("role") == "user" for item in items) != prefix.user_turns):
        return False
    user, *tail = items[-len(prefix.items):]
    original_user, *original_tail = prefix.items
    if user.get("role") != "user" or user.get("content") != original_user.get("content"):
        return False

    def native_serialization(item):
        # The pinned app-server omits the optional JSON null for reasoning
        # content. Its summary, ciphertext and IDs must still match exactly.
        if item.get("type") == "reasoning" and item.get("content") is None:
            return {key: value for key, value in item.items() if key != "content"}
        return item

    return list(map(native_serialization, tail)) == list(map(native_serialization, original_tail))


def first_tool_cut(first, following, catalog, invoke, *, shell_arguments=None):
    """Compatibility wrapper for the first-decision transcript probe."""
    requests = (first, following)
    result = validated_prefix(lambda i: requests[i] if i < len(requests) else None, catalog, invoke,
                              shell_arguments=shell_arguments)
    if result.divergent_tool is None:
        raise ResumeUnavailable("The first native receipt did not diverge")
    return result.items


class AppServer:
    def __init__(self, process, timeout):
        self.process = process
        self.deadline = monotonic() + timeout
        self.pending = Queue()
        self.ordinal = 0
        Thread(target=self.read, daemon=True).start()

    def read(self):
        try:
            for line in self.process.stdout:
                self.pending.put(json.loads(line))
        finally:
            self.pending.put(None)

    def receive(self):
        try:
            record = self.pending.get(timeout=max(0, self.deadline - monotonic()))
        except Empty as exc:
            raise TimeoutError("Native Codex continuation timed out") from exc
        if record is None:
            raise ResumeUnavailable("Native Codex app-server closed the session")
        return record

    def send(self, message):
        self.process.stdin.write(json.dumps(message) + "\n")
        self.process.stdin.flush()

    def call(self, method, params):
        self.ordinal += 1
        self.send({"id": self.ordinal, "method": method, "params": params})
        while True:
            record = self.receive()
            if record.get("id") == self.ordinal and "method" not in record:
                if "error" in record:
                    raise ResumeUnavailable(f"Native Codex refused {method}")
                return record["result"]
            self.reject_server_request(record)

    def reject_server_request(self, record):
        if "method" in record and "id" in record:
            self.send({"id": record["id"], "error": {"code": -32601, "message": "Unavailable"}})


def run_session(argv, env, model, cwd, effort, timeout, *, prompt=None, items=None, prepare=None,
                trace=None):
    """Initialize the client, then run an optional workspace gate before any turn.

    The gate may supply retained items or return False when no turn is needed.
    """
    def text_input(text):
        return [{"type": "text", "text": text, "text_elements": []}]

    with subprocess.Popen(argv, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, text=True) as process:
        try:
            client = AppServer(process, timeout)
            client.call("initialize", {"clientInfo": {"name": "tmerge", "version": "1"},
                                       "capabilities": {"experimentalApi": True}})
            client.send({"method": "initialized"})
            thread = client.call("thread/start", {"model": model, "cwd": cwd, "ephemeral": True,
                                                  "approvalPolicy": "never", "sandbox": "read-only"})["thread"]["id"]
            if prepare is not None:
                items = prepare()
                if items is False:
                    return True, 0
            if items is not None:
                client.call("thread/inject_items", {"threadId": thread, "items": items})
            inputs = [] if prompt is None else text_input(prompt)
            turn = client.call("turn/start", {"threadId": thread, "input": inputs, "effort": effort})["turn"]["id"]
            while True:
                record = client.receive()
                if record.get("method") == "turn/completed":
                    notice = record["params"]
                    if notice["threadId"] == thread and notice["turn"]["id"] == turn:
                        mark(trace, "cli_turn_completed")
                        break
                client.reject_server_request(record)
            passed = notice["turn"]["status"] == "completed"
            return passed, 0
        finally:
            with span(trace, "cli_exit"):
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def run_prefix(argv, env, items, model, cwd, effort, timeout, *, trace=None):
    """Resume injected native history with an empty turn and no extra prompt."""
    return run_session(argv, env, model, cwd, effort, timeout, items=items, trace=trace)[0]
