"""A memory-only counter with a file mailbox for headless clone tests."""

import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import time


def send(path, value):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value))
    temporary.replace(path)


def receive(path, timeout):
    deadline = time.monotonic() + timeout
    claimed = path.with_suffix(".received")
    while True:
        try:
            path.replace(claimed)
        except FileNotFoundError:
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Timed out waiting for {path}")
            time.sleep(0.005)
        else:
            try:
                return json.loads(claimed.read_text())
            finally:
                claimed.unlink(missing_ok=True)


def request(directory, command, argument=None, timeout=10):
    with TemporaryDirectory(prefix="call-", dir=directory) as reply_directory:
        reply = Path(reply_directory)
        send(directory / "request", [reply.name, command, argument])
        status, value = receive(reply / "reply", timeout)
    if status != "ok":
        raise RuntimeError(value)
    return value


def serve(directory, counter=0):
    directory.mkdir(exist_ok=True)
    send(directory / "ready", os.getpid())
    while directory.exists():
        try:
            reply_directory, command, argument = receive(directory / "request", 0.1)
        except TimeoutError:
            continue
        reply = directory / reply_directory / "reply"
        if not reply.parent.is_dir():
            # An abandoned request can remain queued when its caller times out.
            continue
        try:
            if command == "add":
                counter += argument
            elif command == "fork":
                # Local backend only. TClone forks this process from the host.
                if os.fork() == 0:
                    try:
                        serve(Path(argument), counter)
                    finally:
                        os._exit(0)
            elif command != "read":
                raise ValueError(f"Unknown command: {command}")
        except (ValueError, TypeError, OSError) as exc:
            response = ["error", str(exc)]
        else:
            response = ["ok", None if command == "fork" else counter]
        try:
            send(reply, response)
        except FileNotFoundError:
            # The caller removed its reply mailbox after timing out.
            pass


def serve_group(directory, *, subtree=False):
    directory.mkdir(exist_ok=True)
    for name in ("left", "right"):
        if os.fork() == 0:
            if name == "left" and subtree:
                if os.fork() == 0:
                    serve(directory / "left-child")
                    os._exit(0)
                os.waitpid(-1, 0)
                raise SystemExit("The nested worker exited")
            serve(directory / name)
            os._exit(0)
    os.waitpid(-1, 0)
    raise SystemExit("A worker exited")


def workspace_command(action, args):
    from workspace_storage import CONTAINER_WORKSPACE, FileWorkspace

    workspace = FileWorkspace(CONTAINER_WORKSPACE)
    if action == "snapshot":
        return {name: data.hex() for name, data in workspace.snapshot().items()}
    if action == "read":
        data = workspace.read(*args)
        return data.hex() if data is not None else None
    if action == "write":
        name, data = args
        workspace.write(name, bytes.fromhex(data))
    elif action == "delete":
        workspace.delete(*args)
    elif action == "install":
        workspace.install({name: bytes.fromhex(data) for name, data in args[0].items()})
    else:
        raise ValueError("Unknown workspace command")


if __name__ == "__main__":
    if sys.argv[1] == "serve":
        import signal

        signal.signal(signal.SIGCHLD, signal.SIG_IGN)
        serve(Path(sys.argv[2]))
    elif sys.argv[1] in ("serve-group", "serve-subtrees"):
        serve_group(Path(sys.argv[2]), subtree=sys.argv[1] == "serve-subtrees")
    elif sys.argv[1] == "request":
        print(json.dumps(request(Path(sys.argv[2]), *json.loads(sys.argv[3]))))
    elif sys.argv[1] == "workspace":
        print(json.dumps(workspace_command(sys.argv[2], json.load(sys.stdin))))
    else:
        raise SystemExit("Expected serve or request")
