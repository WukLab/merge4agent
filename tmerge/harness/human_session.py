"""A small example of a human branch using the same publication authority."""

from contextlib import closing
import json

from tmerge.gateway import Status
from tmerge.runtime.backends import ForkBackend
from tmerge.runtime.demo import CounterWorkspace
from tmerge.runtime.inference_handoff import DraftInference
from tmerge.runtime.model_request import request_digest
from tmerge.runtime.replay import ReplayCoordinator, ToolCall, run_trace


def run_demo():
    class ScriptedProvider:
        def request(self, _payload):
            return "1", 0

    provider = ScriptedProvider()
    ledger = DraftInference(provider)
    with closing(ForkBackend(demo=True)) as backend:
        workspace = CounterWorkspace(backend)
        root = backend.start()

        def execute(owner, calls, expected=None):
            return run_trace(calls, lambda call: workspace.invoke(owner, call), expected)

        with closing(ReplayCoordinator(root, fork=workspace.fork, execute=execute, observe=None)) as authority:
            with authority.begin(merge_policy="replay") as draft:
                opening = '{"instruction":"increment the counter"}'
                ledger.request(opening)
                old = authority.call(draft, ToolCall("read"))
                draft_request = json.dumps({"counter": old})
                amount, _ = ledger.request(draft_request)
                ledger.close()
                with authority.begin(merge_policy="replay") as person:
                    authority.call(person, ToolCall("add", (10,)))
                    if authority.finish(person).status is not Status.COMMITTED:
                        raise RuntimeError("The person's edit did not publish")
                authority.call(draft, ToolCall("add", (int(amount),)))
                if authority.finish(draft).status is not Status.CONFLICT:
                    raise RuntimeError("Expected the old read to be rejected")
            with authority.begin(merge_policy="replay") as resumed:
                if ledger.match(0, request_digest(opening)) is None:
                    raise RuntimeError("The opening reply should match")
                heard = authority.call(resumed, ToolCall("read"))
                changed = json.dumps({"counter": heard})
                if ledger.match(1, request_digest(changed)) is not None:
                    raise RuntimeError("The changed read should invalidate the next request")
                amount, _ = provider.request(changed)
                authority.call(resumed, ToolCall("add", (int(amount),)))
                if authority.finish(resumed).status is not Status.COMMITTED:
                    raise RuntimeError("The updated branch did not publish")
            with authority.read_head() as head:
                final = workspace.invoke(head, ToolCall("read"))
    return (
        "The agent forks version 0.",
        f"The agent reads {old} and drafts an increment.",
        "The person forks version 0.",
        "The person adds 10 and publishes version 1.",
        "The agent's draft is stale.",
        "The agent replays on version 1 and reuses its opening model reply.",
        f"The agent calls the model again after reading {heard} instead of {old}.",
        "The agent adds 1 and publishes version 2.",
        f"The counter is {final}.",
    )


def run_person(invoke, *, restart=False):
    """Treat commands from the controlling terminal as a human tool session."""
    with open("/dev/tty", "r", encoding="utf-8") as source, open("/dev/tty", "w", encoding="utf-8") as output:
        if restart:
            print("The workspace changed. Re-enter your commands on the latest version.", file=output)
        print("Commands run in your workspace fork. Enter .publish to finish or .quit to discard it.", file=output)
        while True:
            print("workspace> ", file=output, end="", flush=True)
            command = source.readline()
            if not command or command.strip() == ".quit":
                raise RuntimeError("The person ended the session without publishing")
            command = command.rstrip("\n")
            if command == ".publish":
                invoke(ToolCall("done"))
                return {"completed": True, "calls": 0}
            if command.strip():
                result = invoke(ToolCall("shell", (command,)))
                print(json.dumps(result, ensure_ascii=False), file=output)
