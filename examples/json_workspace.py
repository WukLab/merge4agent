"""A forkable JSON workspace with two branches and an exact replay."""

from contextlib import closing, contextmanager
import json
from pathlib import Path
from shutil import copyfile
from tempfile import TemporaryDirectory

from tmerge.gateway import Status
from tmerge.runtime.replay import ReplayCoordinator, ToolCall, ToolRejected, run_trace


class JsonWorkspace:
    def require_quiescent(self, owner):
        # Calls return only after they close the file. A parse checks the copy boundary.
        if not isinstance(json.loads(owner.read_text()), dict):
            raise ToolRejected("Expected a JSON object")

    @contextmanager
    def fork(self, owner):
        self.require_quiescent(owner)
        with TemporaryDirectory() as directory:
            branch = Path(directory) / "workspace.json"
            copyfile(owner, branch)
            yield branch

    def invoke(self, owner, call):
        data = json.loads(owner.read_text())
        if call.name == "get" and len(call.args) == 1:
            return data.get(call.args[0])
        if call.name == "set" and len(call.args) == 2:
            key, value = call.args
            data[key] = value
            temporary = owner.with_suffix(".tmp")
            temporary.write_text(json.dumps(data, sort_keys=True))
            temporary.replace(owner)
            return {"written": key}
        raise ToolRejected("Expected get(key) or set(key, value)")

    def execute(self, owner, calls, expected=None):
        return run_trace(calls, lambda call: self.invoke(owner, call), expected)


def run():
    workspace = JsonWorkspace()
    with TemporaryDirectory() as directory:
        root = Path(directory) / "workspace.json"
        root.write_text('{"count": 0}')
        with closing(ReplayCoordinator(root, fork=workspace.fork, execute=workspace.execute, observe=None)) as authority:
            with authority.begin() as writer, authority.begin() as reader:
                original = authority.call(reader, ToolCall("get", ("count",)))
                authority.call(reader, ToolCall("set", ("summary", original)))
                authority.call(writer, ToolCall("set", ("count", 7)))
                if authority.finish(writer).status is not Status.COMMITTED:
                    raise RuntimeError("The writer failed to publish")
                stale = authority.finish(reader)
                if stale.status is not Status.CONFLICT:
                    raise RuntimeError("Expected the stale read to fail validation")
            with authority.begin() as redo:
                latest = authority.call(redo, ToolCall("get", ("count",)))
                authority.call(redo, ToolCall("set", ("summary", latest)))
                if authority.finish(redo).status is not Status.COMMITTED:
                    raise RuntimeError("The replay failed to publish")
            with authority.read_head() as head:
                return stale.mismatch, json.loads(head.read_text())


if __name__ == "__main__":
    index, state = run()
    print(f"Replay detected a changed response at tool {index + 1}.")
    print(json.dumps(state, sort_keys=True))
