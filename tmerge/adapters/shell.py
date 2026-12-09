"""An isolated directory served by an existing TClone container."""

from contextlib import contextmanager
import json

from tmerge.runtime.replay import ToolCall, ToolRejected, run_trace


WORKER = ("python3", "-I", "/usr/local/lib/tmerge/shell_worker.py")
ISOLATION = (
    "--network=none", "--ipc=private", "--image-volume=ignore",
    "--cap-drop=all", "--security-opt=no-new-privileges", "--pids-limit=128",
)


class ShellWorkspace:
    """The shell command receives only the selected container as its workspace."""

    def __init__(self, backend):
        self.backend = backend
        self.replay_mismatch = None

    def start(self):
        return self.backend.start("sleep", "infinity", mailboxes=(), run_options=ISOLATION)

    def require_quiescent(self, owner, **_):
        self.backend.exec(owner, *WORKER, "check-quiescent")

    @contextmanager
    def fork(self, owner, **_):
        self.require_quiescent(owner)
        with self.fork_checked(owner) as child:
            yield child

    @contextmanager
    def fork_checked(self, owner, **_):
        child = self.backend.clone(owner, verify=True)
        try:
            yield child
        finally:
            self.backend.discard(child)

    def siblings(self, owner, scopes):
        self.require_quiescent(owner)
        children = self.backend.clone_many(owner, len(scopes), verify=True)
        for child, scope in zip(children, scopes, strict=True):
            scope.callback(self.backend.discard, child)
        return children

    def invoke(self, owner, call):
        if call == ToolCall("done"):
            return {"done": True}
        if call.name != "shell" or len(call.args) != 1:
            raise ToolRejected("Expected a shell command")
        command, = call.args
        if not isinstance(command, str) or not 0 < len(command) <= 64_000 or "\0" in command:
            raise ToolRejected("Invalid shell command")
        return json.loads(self.backend.exec(owner, *WORKER, stdin=command, user="65532:65532"))

    def execute(self, owner, calls, expected=None):
        return run_trace(calls, lambda call: self.invoke(owner, call), expected)
