"""Branch-local reply reuse for headless MCP sessions."""

from dataclasses import dataclass
import json
from threading import Condition
from time import perf_counter


@dataclass
class Request:
    key: str
    payload: str
    response: object = None
    failed: bool = False
    wire_payload: bytes | None = None


def differences(expected, actual):
    """Describe changed fields without exporting prompt or tool-result text."""
    left, right = json.loads(expected), json.loads(actual)
    changed = [key for key in sorted(left.keys() | right.keys()) if left.get(key) != right.get(key)]
    if not changed:
        return ["wire-or-version-headers"]
    causes = []
    for field in changed:
        if field == "messages":
            causes.append("messages-or-tool-results")
        elif field == "input":
            causes.append("input-or-tool-results")
        elif field == "system":
            def text(value):
                return value if isinstance(value, str) else " ".join(
                    item.get("text", "") for item in value or () if isinstance(item, dict))

            a, b = text(left.get(field)), text(right.get(field))
            causes.append("system-text-date-cwd-or-harness" if a != b else "system-cache-control")
        else:
            causes.append(field)
    return causes


class DraftReplies:
    """Match model calls by order and auxiliary requests by exact key."""

    def __init__(self):
        self.changed = Condition()
        self.main = []
        self.aux = {}
        self.aux_used = {}
        self.next_turn = 0
        self.closed = False
        self.diverged = False
        self.retired = False
        self.reused_output = 0
        self.native_tools = []
        self.native_completed = False

    def remaining_output(self, limit):
        with self.changed:
            return max(0, limit - self.reused_output)

    def account_output(self, tokens):
        with self.changed:
            self.reused_output += tokens

    def register(self, key, payload, *, auxiliary, wire_payload=None):
        with self.changed:
            if self.retired:
                return None
            entry = Request(key, payload, wire_payload=wire_payload)
            (self.aux.setdefault(key, []) if auxiliary else self.main).append(entry)
            self.changed.notify_all()
            return entry

    def complete(self, entry, response=None):
        with self.changed:
            entry.response = response
            entry.failed = response is None or response.error or not 200 <= response.status < 300
            self.changed.notify_all()

    def native_request(self, index, timeout):
        with self.changed:
            if not self.changed.wait_for(lambda: index < len(self.main) or self.closed, timeout):
                raise TimeoutError("Draft transcript did not advance")
            return self.main[index].wire_payload if index < len(self.main) else None

    def observe_native_tool(self, call, result):
        with self.changed:
            self.native_tools.append((call, json.dumps(result, sort_keys=True)))

    def native_tool(self, index):
        with self.changed:
            return self.native_tools[index]

    def native_finished(self, checked_tools):
        with self.changed:
            return self.native_completed and len(self.native_tools) == checked_tools

    def native_recovery_cut(self, checked_tools):
        """An ended draft may resume only after every observed tool receipt."""
        with self.changed:
            return self.closed and not self.native_completed and len(self.native_tools) == checked_tools

    def close(self, *, native_completed=False):
        with self.changed:
            self.native_completed = native_completed
            self.closed = True
            self.changed.notify_all()

    def retire(self):
        with self.changed:
            self.retired = self.closed = True
            self.changed.notify_all()

    def match(self, key, payload, *, auxiliary):
        started = perf_counter()
        with self.changed:
            if auxiliary:
                turn = self.aux_used.get(key, 0)
                entries = self.aux.get(key, ())
                if turn >= len(entries):
                    return None, {"cause": "auxiliary-request", "auxiliary": True}
                self.aux_used[key] = turn + 1
            else:
                turn = self.next_turn
                self.next_turn += 1
                if self.diverged:
                    return None, {"cause": "after-divergence", "turn": turn}
                entries = self.main
                self.changed.wait_for(lambda: turn < len(entries) or self.closed)
                if turn >= len(entries):
                    self.diverged = self.retired = True
                    return None, {"cause": "draft-ended", "turn": turn, "auxiliary": False}
            entry = entries[turn]
            if entry.key == key:
                self.changed.wait_for(lambda: entry.response is not None or entry.failed or self.closed)
                if entry.response is not None and not entry.failed:
                    return entry.response, {"turn": turn, "auxiliary": auxiliary,
                                            "wait_s": perf_counter() - started}
                cause = "draft-response-unavailable"
            else:
                cause = "request-changed"
            if not auxiliary:
                self.diverged = self.retired = True
            return None, {"cause": cause, "turn": turn, "auxiliary": auxiliary, "draft_digest": entry.key,
                          "fields": differences(entry.payload, payload), "wait_s": perf_counter() - started}
