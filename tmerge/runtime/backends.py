"""Local process and TClone container checkpoint backends."""

from dataclasses import dataclass, field
from contextlib import ExitStack, contextmanager, nullcontext
import json
import os
from pathlib import Path
from selectors import DefaultSelector, EVENT_READ, EVENT_WRITE
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Condition, Event, Lock
import time
from uuid import uuid4

from .lifecycle import timed as effect_timed
from .worker import request
from .lifecycle import span


class ContainerCommandError(RuntimeError):
    """The container launcher returned a non-zero status."""

    def __init__(self, argv, returncode, detail):
        self.returncode = returncode
        super().__init__(f"{' '.join(argv)} exited {returncode}: {detail}")


@dataclass(frozen=True)
class Checkpoint:
    name: str
    lock: Lock = field(default_factory=Lock, compare=False, repr=False)
    restored: bool = False
    uncertain: Event = field(default_factory=Event, compare=False, repr=False)


@dataclass
class ToolClient:
    client: object
    active: int = 0
    idle: Condition = field(default_factory=Condition)

    @contextmanager
    def lease(self):
        with self.idle:
            self.active += 1
        try:
            yield self.client
        finally:
            with self.idle:
                self.active -= 1
                self.idle.notify_all()

    def close(self):
        with self.idle:
            self.idle.wait_for(lambda: not self.active)
        self.client.close()


class ForkBackend:
    """Use real CoW process forks so the protocol runs on Linux and macOS."""

    def __init__(self, *, demo=False):
        self.demo = demo
        self.directory = TemporaryDirectory(prefix="tmerge-")
        self.roots = []

    def _path(self, checkpoint):
        return Path(self.directory.name) / checkpoint.name

    def _ready(self, checkpoint):
        marker = self._path(checkpoint) / "ready"
        deadline = time.monotonic() + 10
        while not marker.exists():
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Worker {checkpoint.name} did not start")
            time.sleep(0.005)
        return checkpoint

    def start(self):
        # Hide only the fork warning in the demo worker process.
        checkpoint = Checkpoint(uuid4().hex)
        flags = ["-W", "ignore:This process:DeprecationWarning:__main__"] if self.demo else []
        self.roots.append(subprocess.Popen([
            sys.executable, *flags, str(Path(__file__).with_name("worker.py")),
            "serve", str(self._path(checkpoint)),
        ], start_new_session=True))
        return self._ready(checkpoint)

    def clone(self, source):
        checkpoint = Checkpoint(uuid4().hex)
        with source.lock:
            request(self._path(source), "fork", str(self._path(checkpoint)))
        return self._ready(checkpoint)

    def call(self, checkpoint, command, argument=None):
        with checkpoint.lock:
            return request(self._path(checkpoint), command, argument)

    @staticmethod
    def _retire_mailbox(path):
        # Move the tree away from its original path before rmtree. A late writer
        # can only address the old path, so it cannot race directory removal.
        with TemporaryDirectory(dir=path.parent, prefix="tmerge-retired-") as retired:
            try:
                path.rename(Path(retired) / "mailbox")
            except FileNotFoundError:
                pass

    def discard(self, checkpoint):
        with checkpoint.lock:
            self._retire_mailbox(self._path(checkpoint))

    def close(self):
        try:
            self._retire_mailbox(Path(self.directory.name))
            self.directory.cleanup()
        finally:
            for process in self.roots:
                try:
                    process.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    process.wait(timeout=2)


class TCloneBackend:
    """Run and checkpoint independently isolated TClone containers."""

    mailbox = "/tmp/tmerge"

    def __init__(self, podman, image, *, batch_inspect=False):
        self.podman = podman
        self.image = image
        self.batch_inspect = batch_inspect
        self.containers = []
        self.tool_clients = {}

    @contextmanager
    def tool_client(self, checkpoint, key, connect, *, concurrent=False):
        """Lease private transport and drain it before capturing the workspace."""
        with checkpoint.lock, ExitStack() as starting:
            if checkpoint.uncertain.is_set():
                raise RuntimeError("The checkpoint has an unresolved worker request")
            clients = self.tool_clients.setdefault(checkpoint.name, {})
            if key not in clients:
                clients[key] = ToolClient(connect())
            entry = clients[key]
            client = starting.enter_context(entry.lease())
            if not concurrent:
                yield client
                return
            lease = starting.pop_all()
        with lease:
            yield client

    def resident_request(self, checkpoint, argv, command, payload=None, *, user=None, concurrent=False,
                         timeout=120, timings=None):
        from .resident import ContainerWorker

        started = time.perf_counter()

        def connect():
            before = time.perf_counter()
            worker = ContainerWorker(self, checkpoint, argv, user=user)
            if timings is not None:
                timings["worker_startup_s"] = time.perf_counter() - before
            return worker

        with self.tool_client(checkpoint, (argv, user), connect, concurrent=concurrent) as worker:
            if timings is not None:
                elapsed = time.perf_counter() - started
                timings["checkpoint_lock_s"] = max(0.0, elapsed - timings.get("worker_startup_s", 0.0))
                timings["dispatch_at_s"] = time.perf_counter()
                timings["dispatch_wall_ns"] = time.time_ns()
            try:
                return worker.request(command, payload, timeout=timeout)
            except BaseException:
                checkpoint.uncertain.set()
                raise

    def _close_tool_clients(self, name):
        # Keep the entries reachable on failure so disposal can still retire them.
        clients = self.tool_clients.get(name, {})
        for key in tuple(clients):
            clients[key].close()
            del clients[key]
        self.tool_clients.pop(name, None)

    def stop_tool_clients(self, checkpoint):
        with checkpoint.lock:
            self._close_tool_clients(checkpoint.name)

    def _run(self, *args, stdin=None):
        argv = [*self.podman, *args]
        result = subprocess.run(argv, input=stdin, text=True, capture_output=True, timeout=120)
        if result.returncode:
            detail = result.stderr.strip() or result.stdout.strip()
            raise ContainerCommandError(argv, result.returncode, detail)
        return result.stdout

    def _profiled_exec(self, args, stdin, timings):
        """Timestamp stdout independently of process exit and pipe closure."""
        argv = [*self.podman, *args]
        payload = memoryview(stdin.encode() if stdin is not None else b"")
        streams = {"stdout": bytearray(), "stderr": bytearray()}
        end = time.monotonic() + 120
        with subprocess.Popen(argv, stdin=subprocess.PIPE if stdin is not None else None,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process, DefaultSelector() as poll:
            for name in streams:
                poll.register(getattr(process, name), EVENT_READ, name)
            if process.stdin is not None:
                poll.register(process.stdin, EVENT_WRITE, "stdin")
            try:
                while poll.get_map():
                    if time.monotonic() >= end:
                        raise subprocess.TimeoutExpired(argv, 120)
                    for key, _ in poll.select(max(0, end - time.monotonic())):
                        name, stream = key.data, key.fileobj
                        if name == "stdin":
                            try:
                                if payload:
                                    payload = payload[os.write(key.fd, payload[:4096]):]
                            except BrokenPipeError:
                                payload = payload[len(payload):]
                            if not payload:
                                poll.unregister(stream)
                                stream.close()
                            continue
                        data = os.read(key.fd, 65536)
                        if data:
                            streams[name].extend(data)
                            if name == "stdout" and b"\n" in data and "stdout_line_at_s" not in timings:
                                timings["stdout_line_at_s"] = time.perf_counter()
                        else:
                            timings[f"{name}_eof_at_s"] = time.perf_counter()
                            poll.unregister(stream)
                status = process.wait(timeout=max(0, end - time.monotonic()))
            except BaseException:
                process.kill()
                raise
        stdout = streams["stdout"].decode()
        if status:
            detail = streams["stderr"].decode().strip() or stdout.strip()
            raise ContainerCommandError(argv, status, detail)
        return stdout

    def _allocate(self, *, restored=False):
        checkpoint = Checkpoint(f"tmerge-{uuid4().hex}", restored=restored)
        self.containers.append(checkpoint.name)
        return checkpoint

    def start(self, *command, mailboxes=("",), run_options=()):
        checkpoint = self._allocate()
        self._run("run", "-d", "--name", checkpoint.name, *run_options, self.image, *command)
        for mailbox in mailboxes:
            marker = f"{self.mailbox}/{mailbox}/ready"
            self._run("exec", checkpoint.name, "sh", "-ec",
                      'for i in $(seq 1 100); do [ -f "$1" ] && exit 0; '
                      'sleep 0.1; done; exit 1', "wait-worker", marker)
        return checkpoint

    def clone(self, source, *, persistent=False, verify=False, handoff_trace=None):
        mode = "async" if persistent == "async" else "sync"
        flags = (f"--persistent={mode}",) if persistent or source.restored else ()
        with source.lock:
            if source.uncertain.is_set():
                raise RuntimeError("Cannot clone a checkpoint with an unresolved worker request")
            self._close_tool_clients(source.name)
            if source.uncertain.is_set():
                raise RuntimeError("Cannot clone a checkpoint with an unresolved worker request")
            checkpoint = self._allocate()
            try:
                with span(handoff_trace, "fork_create"):
                    self._run("container", "clone", "--live", *flags, "--name",
                              checkpoint.name, source.name)
            except BaseException as exc:
                self._rollback(checkpoint, exc)
                raise
        if verify:
            try:
                with span(handoff_trace, "fork_verify"):
                    self.verify_parent(checkpoint, source)
            except BaseException as exc:
                self._rollback(checkpoint, exc)
                raise
        if source.restored and not persistent:
            # The pinned TClone live child can exit when the source came from
            # disk. Its synchronous image still captures the source correctly.
            try:
                restored = self.restore(checkpoint)
            except BaseException as exc:
                self._rollback(checkpoint, exc)
                raise
            try:
                if verify:
                    self.verify_parent(restored, checkpoint)
                self.discard(checkpoint)
            except BaseException as exc:
                self._rollback(restored, exc)
                self._rollback(checkpoint, exc)
                raise
            return restored
        return checkpoint

    def clone_many(self, source, count, *, verify=False):
        """Fan out one frozen live source into independently owned siblings."""
        if type(count) is not int or count < 2:
            raise ValueError("Batch cloning requires at least two siblings")
        if source.restored:
            raise ValueError("Live batch cloning requires a source that was not restored from disk")
        with source.lock:
            if source.uncertain.is_set():
                raise RuntimeError("Cannot clone a checkpoint with an unresolved worker request")
            self._close_tool_clients(source.name)
            if source.uncertain.is_set():
                raise RuntimeError("Cannot clone a checkpoint with an unresolved worker request")
            prefix = f"tmerge-{uuid4().hex}"
            children = tuple(Checkpoint(f"{prefix}-{index}") for index in range(count))
            self.containers.extend(child.name for child in children)
            try:
                self._run("container", "clone", "--live", "--copies", str(count),
                          "--name", prefix, source.name)
                if verify:
                    self.verify_parents(children, source)
            except BaseException as exc:
                for child in children:
                    self._rollback(child, exc)
                raise
        return children

    def call(self, checkpoint, command, argument=None, *, worker=""):
        with checkpoint.lock:
            try:
                output = self._run("exec", checkpoint.name, "python3", "/worker.py",
                                   "request", f"{self.mailbox}/{worker}", json.dumps([command, argument]))
                return json.loads(output)
            except Exception:
                checkpoint.uncertain.set()
                raise

    def exec(self, checkpoint, *command, stdin=None, user=None, concurrent=False, timings=None):
        """Execute in a container. Concurrent calls require an externally pinned checkpoint."""
        options = () if user is None else ("--user", user)
        if stdin is not None:
            options += ("-i",)
        with nullcontext() if concurrent else checkpoint.lock:
            args = ("exec", *options, checkpoint.name, *command)
            if timings is not None:
                timings["dispatch_at_s"] = time.perf_counter()
                timings["dispatch_wall_ns"] = time.time_ns()
                return self._profiled_exec(args, stdin, timings)
            return self._run(*args, stdin=stdin)

    def copy_to(self, checkpoint, source, target):
        self._run("cp", str(source), f"{checkpoint.name}:{target}")

    def copy_from(self, checkpoint, source, target):
        self._run("cp", f"{checkpoint.name}:{source}", str(target))

    @effect_timed("workspace_retire")
    def discard(self, checkpoint):
        with checkpoint.lock:
            try:
                self._close_tool_clients(checkpoint.name)
            finally:
                self._run("rm", "-f", "--time", "0", "--ignore", checkpoint.name)
                self.retain(checkpoint)

    def _rollback(self, checkpoint, error):
        try:
            self.discard(checkpoint)
        except Exception as cleanup_error:
            error.add_note(f"Could not discard unpublished checkpoint {checkpoint.name}: {cleanup_error}")

    def retain(self, checkpoint):
        """Leave this container in the store when this backend closes."""
        if checkpoint.name in self.containers:
            self.containers.remove(checkpoint.name)

    def inspect(self, checkpoint):
        return json.loads(self._run("inspect", "--format", "{{json .}}", checkpoint.name))

    def verify_parent(self, checkpoint, source):
        if self.batch_inspect:
            return self.verify_parents((checkpoint,), source)
        expected = self._run("inspect", "--format", "{{.Id}}", source.name).strip()
        observed = self._run("inspect", "--format", "{{.Tfork.SourceID}}",
                             checkpoint.name).strip()
        if not expected or observed != expected or checkpoint.name == source.name:
            raise RuntimeError("Container is not a live fork of the requested source")

    def verify_parents(self, children, source):
        if not self.batch_inspect:
            for child in children:
                self.verify_parent(child, source)
            return
        if any(child.name == source.name for child in children):
            raise RuntimeError("Cannot verify the source as its own child")
        output = self._run("inspect", "--format", "{{json .}}", source.name,
                           *(child.name for child in children))
        records = [json.loads(line) for line in output.splitlines()]
        if (len(records) != 1 + len(children) or not records[0].get("Id") or
                any((child.get("Tfork") or {}).get("SourceID") != records[0]["Id"] for child in records[1:])):
            raise RuntimeError("Containers are not live forks of the requested source")

    def host_pids(self, checkpoint):
        """Return processes in the checkpoint's private Linux PID namespace."""
        init = self.inspect(checkpoint)["State"]["Pid"]
        namespace = os.readlink(f"/proc/{init}/ns/pid")
        if namespace == os.readlink("/proc/self/ns/pid"):
            raise RuntimeError("The checkpoint does not have a private PID namespace")
        pids = []
        for process in Path("/proc").iterdir():
            if not process.name.isdecimal():
                continue
            try:
                member = os.readlink(process / "ns/pid")
            except (FileNotFoundError, ProcessLookupError, PermissionError):
                continue
            if member == namespace:
                pids.append(int(process.name))
        if init not in pids:
            raise RuntimeError(f"Checkpoint init {init} left its PID namespace")
        return tuple(pids)

    def worker_pid(self, checkpoint, worker):
        with checkpoint.lock:
            return int(self._run("exec", checkpoint.name, "cat", f"{self.mailbox}/{worker}/ready"))

    def rootfs(self, checkpoint):
        path = Path(self._run("inspect", "--format", "{{.Rootfs}}", checkpoint.name).strip())
        if not path.is_absolute() or path == Path("/") or not path.is_dir():
            raise RuntimeError("TClone checkpoint does not expose a host root filesystem")
        return path

    def image_dir(self, checkpoint, *, wait=False):
        metadata = json.loads(self._run("inspect", "--format", "{{json .Tfork}}", checkpoint.name))
        if wait and metadata.get("DumpStatus") == "inflight" and metadata.get("ImageDir"):
            directory = Path(metadata["ImageDir"])
            deadline = time.monotonic() + 60
            while not (directory / ".dump.done").is_file():
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"Checkpoint for {checkpoint.name} did not finish")
                time.sleep(.05)
            return directory
        if metadata.get("DumpStatus") != "done" or not metadata.get("ImageDir"):
            raise RuntimeError(f"Checkpoint for {checkpoint.name} is incomplete")
        return Path(metadata["ImageDir"])

    @effect_timed("fork_restore")
    def restore(self, checkpoint):
        restored = self._allocate(restored=True)
        try:
            self._run("container", "tfork-restore", "--name", restored.name, checkpoint.name)
        except BaseException as exc:
            self._rollback(restored, exc)
            raise
        return restored

    @staticmethod
    def supports_async_backup():
        # The native asynchronous dump moves its helper out of the frozen
        # source through this kernel device. The synchronous dump does not.
        return Path("/dev/reparent").is_char_device()

    @contextmanager
    def persistent_backup(self, owner, *, asynchronous=False):
        """Hold a complete TClone memory and rootfs snapshot for rollback."""
        snapshot = self.clone(owner, persistent="async" if asynchronous else True, verify=True)
        try:
            if not asynchronous:
                self.image_dir(snapshot)
            yield snapshot
        finally:
            self.discard(snapshot)

    def close(self):
        try:
            for name in tuple(self.tool_clients):
                self._close_tool_clients(name)
        finally:
            if self.containers:
                self._run("rm", "-f", "--time", "0", "--ignore", *reversed(self.containers))
