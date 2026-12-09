"""Scripted branches on a real process-fork workspace."""

from contextlib import ExitStack, closing, contextmanager
import json

from .backends import ForkBackend
from .branches import run_branches
from .footprints import Footprint
from .model_calls import Grade
from .replay import ToolCall


class CounterWorkspace:
    """The worker implements reading and incrementing a private counter."""

    def __init__(self, backend):
        self.backend = backend

    @contextmanager
    def fork(self, owner):
        child = self.backend.clone(owner)
        try:
            yield child
        finally:
            self.backend.discard(child)

    @contextmanager
    def siblings(self, owner, count):
        with ExitStack() as branches:
            yield tuple(branches.enter_context(self.fork(owner)) for _ in range(count))

    def invoke(self, owner, call, **_):
        return self.backend.call(owner, call.name, *call.args)

    def is_read(self, call):
        return call.name == "read"

    def tool_footprint(self, call, _):
        keys = frozenset({("counter",)})
        return Footprint(reads=keys, deterministic=True) if self.is_read(call) else Footprint(writes=keys)

    def live_containers(self):
        return 0

    def run(self, branch, invoke, model, _):
        model.request(json.dumps({"branch": branch, "step": "start"}))
        value = invoke(ToolCall("read"))
        text, _ = model.request(json.dumps({"branch": branch, "counter": value}))
        invoke(ToolCall("add", (json.loads(text),)))
        return True

    def completed(self, value):
        return value is True

    def grade(self, owner, branches, _):
        value = self.backend.call(owner, "read")
        correct = value == sum(branches)
        return Grade(correct, (correct,) * len(branches), {"counter": value})

    def lost_updates(self, *_):
        return None


class ScriptedModel:
    def request_with_usage(self, message):
        request = json.loads(message)
        return {"content": json.dumps(request["branch"]), "tokens": 0}


def run_demo():
    with closing(ForkBackend(demo=True)) as backend:
        root = backend.start()
        workspace = CounterWorkspace(backend)
        return run_branches(workspace, root, (1, 2), {}, ScriptedModel(),
                            ordering=lambda drafts: min(draft.actor for draft in drafts),
                            on_drafts_ready=lambda _: None)


def trace(result):
    if (not result["success"] or result["publication_order"] != [0, 1]
            or result["publication_paths"][1] == "promotion" or result["reused_calls"] != 1
            or not any(call["role"].startswith("replay") and call["turn"] == 1
                       for call in result["model_requests"])):
        raise RuntimeError("The scripted run did not follow the expected replay")
    return (
        "Branch A forks version 0.",
        "Branch B forks version 0.",
        "Branch A adds 1 and publishes version 1.",
        "Branch B's draft is stale.",
        "Branch B replays on version 1.",
        "Branch B reuses its opening model reply.",
        "Branch B calls the model again after reading 1 instead of 0.",
        "Branch B adds 2 and publishes version 2.",
        "The counter is 3.",
    )
