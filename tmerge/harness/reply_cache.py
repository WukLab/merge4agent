"""Request identity and shared provider streams."""

from concurrent.futures import Future
from dataclasses import dataclass
from hashlib import sha256
import json
from threading import Condition


def digest_request(payload, *, route=""):
    """Match all request fields independently of JSON object key order."""
    body = json.dumps(json.loads(payload), sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return sha256((route + "\0" + body).encode()).hexdigest()


def stable_chat_payload(payload):
    """Keep static schemas and actor identity ahead of append-only history."""
    data = json.loads(payload)
    messages = data.pop("messages")
    static = {field: data.pop(field) for field in ("model", "reasoning_effort", "response_format", "tools")
              if field in data}
    goal = next((index for index, message in enumerate(messages) if message["role"] == "user"), None)
    opening = messages if goal is None else messages[:goal + 1]
    affinity = json.dumps([static, opening], ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    key = data.pop("prompt_cache_key", sha256(affinity.encode()).hexdigest())
    return json.dumps({**static, "prompt_cache_key": key, "messages": messages, **data},
                      ensure_ascii=False, separators=(",", ":"))


class GenerationStopped(RuntimeError):
    def __init__(self, recording=None):
        super().__init__("Model delivery stopped")
        self.recording = recording


@dataclass(frozen=True)
class Recording:
    value: object
    elapsed_s: float


class LiveReply:
    """One provider call and its timed stream, shared by branches in the same run."""

    def __init__(self):
        self.changed = Condition()
        self.events = []
        self.result = Future()

    def publish(self, offset, kind, values):
        with self.changed:
            self.events.append((offset, kind, values))
            self.changed.notify_all()

    def finish(self, response=None, *, error=None):
        with self.changed:
            if error is None:
                self.result.set_result(response)
            else:
                self.result.set_exception(error)
            self.changed.notify_all()

    def read(self, index, stop):
        with self.changed:
            while True:
                if stop is not None and stop.is_set():
                    raise GenerationStopped
                if index < len(self.events):
                    return self.events[index], None
                if self.result.done():
                    return None, self.result.result()
                self.changed.wait(timeout=.02 if stop is not None else None)


def billed_request(request):
    return not request.get("replayed") and request.get("source") not in ("shared", "draft-reuse", "stub", "skipped")


def reply_counts(requests):
    return {"first_sent_calls": sum(r.get("source") == "live" for r in requests),
            "shared_reply_calls": sum(r.get("source") == "shared" for r in requests),
            "replayed_calls": sum(bool(r.get("replayed")) for r in requests)}


def annotate_chat(item, replayed):
    usage = dict(item.value)
    usage.update(replayed=bool(replayed), recorded_latency_s=item.elapsed_s)
    return usage
