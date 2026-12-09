"""Local request sockets for processes that must stay outside checkpoints."""

from contextlib import suppress
import json
import os
from pathlib import Path
import socket
from subprocess import DEVNULL, Popen, TimeoutExpired
from time import monotonic, sleep
from uuid import uuid4


def serve(endpoint, dispatch, *, parallel=False):
    """Serve one frame per connection with separate concurrency per workspace."""
    from socketserver import StreamRequestHandler, ThreadingMixIn, UnixStreamServer
    from threading import Thread

    class Handler(StreamRequestHandler):
        def handle(self):
            try:
                command, payload = json.loads(self.rfile.readline())
                if command == "__shutdown__":
                    Thread(target=self.server.shutdown, daemon=True).start()
                    reply = {"result": None}
                else:
                    reply = {"result": dispatch(command, payload)}
            except Exception as error:
                reply = {"error": f"{type(error).__name__}: {error}"}
            self.wfile.write(json.dumps(reply).encode() + b"\n")

    class ParallelServer(ThreadingMixIn, UnixStreamServer):
        pass

    server_type = ParallelServer if parallel else UnixStreamServer
    original_umask = os.umask(0o077)
    try:
        server = server_type(endpoint, Handler)
    finally:
        os.umask(original_umask)
    with server:
        server.serve_forever(poll_interval=.02)


class ContainerWorker:
    """Own a single exec session and connect through that init's private root."""

    def __init__(self, backend, checkpoint, argv, *, user=None):
        state = backend.inspect(checkpoint)["State"]
        pid = state["Pid"]
        if not state["Running"] or type(pid) is not int or pid <= 1:
            raise RuntimeError("A resident worker requires a running workspace")
        self.endpoint = f"/tmp/tmerge-{uuid4().hex[:24]}.sock"
        self.path = Path(f"/proc/{pid}/root{self.endpoint}")
        options = () if user is None else ("--user", user)
        self.process = Popen((*backend.podman, "exec", *options, checkpoint.name, *argv, self.endpoint),
                             stdin=DEVNULL, stdout=DEVNULL, stderr=DEVNULL)
        try:
            deadline = monotonic() + 25
            while not self.path.is_socket():
                if self.process.poll() is not None or monotonic() >= deadline:
                    raise RuntimeError(f"Resident tool worker failed to start in {checkpoint.name}")
                sleep(.005)
        except BaseException:
            self.close()
            raise

    def request(self, command, payload, *, timeout):
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
            client.settimeout(timeout)
            client.connect(str(self.path))
            client.sendall(json.dumps((command, payload)).encode() + b"\n")
            with client.makefile("rb") as stream:
                data = stream.readline()
        if not data:
            raise RuntimeError("The resident tool worker closed without a reply")
        reply = json.loads(data)
        if "error" in reply:
            raise RuntimeError(reply["error"])
        return reply["result"]

    def close(self):
        # The caller holds the checkpoint gate and has drained all requests.
        # Signal the in-container process via its server, then reap the exec.
        if self.process.poll() is None:
            self.stop()
        with suppress(FileNotFoundError):
            self.path.unlink()

    def stop(self):
        with suppress(OSError, ValueError, RuntimeError):
            self.request("__shutdown__", None, timeout=2)
        try:
            self.process.wait(timeout=5)
        except TimeoutExpired as error:
            # The checkpoint must not be captured unless exec has exited.
            self.process.kill()
            self.process.wait(timeout=2)
            raise RuntimeError("The resident tool worker did not shut down cleanly") from error
