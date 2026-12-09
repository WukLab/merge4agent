import json
from pathlib import Path
from subprocess import Popen
import sys
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import monotonic, sleep
import unittest
from unittest.mock import Mock

from .backends import Checkpoint, TCloneBackend
from .resident import ContainerWorker


class ResidentTests(unittest.TestCase):
    def test_socket_keeps_one_process_and_shuts_down(self):
        code = """import os, sys
from tmerge.runtime.resident import serve
def dispatch(name, payload):
    return [os.getpid(), name, payload]
serve(sys.argv[1], dispatch)
"""
        with TemporaryDirectory(dir="/tmp", prefix="rj-") as directory:
            worker = object.__new__(ContainerWorker)
            worker.path = Path(directory) / "sock"
            with Popen((sys.executable, "-B", "-c", code, str(worker.path))) as process:
                worker.process = process
                try:
                    deadline = monotonic() + 3
                    while not worker.path.is_socket() and monotonic() < deadline:
                        sleep(.005)
                    first = worker.request("trace", {"x": 1}, timeout=2)
                    second = worker.request("snapshot", None, timeout=2)
                    self.assertEqual(first, [process.pid, "trace", {"x": 1}])
                    self.assertEqual(second, [process.pid, "snapshot", None])
                finally:
                    worker.close()
                self.assertEqual(process.returncode, 0)

    def test_fork_drain_then_independent_child_client(self):
        backend = TCloneBackend(("podman",), "test")
        parent = Checkpoint("parent")
        started, release, clone_called = Event(), Event(), Event()
        original, replacement, sibling = Mock(), Mock(), Mock()

        def clone_command(*args, **kwargs):
            original.close.assert_called_once()
            clone_called.set()

        def use_parent():
            with backend.tool_client(parent, "calc", lambda: original, concurrent=True):
                started.set()
                release.wait(2)

        backend._run = Mock(side_effect=clone_command)
        parent_job = Thread(target=use_parent)
        parent_job.start()
        child = []
        try:
            self.assertTrue(started.wait(2))
            fork_job = Thread(target=lambda: child.append(backend.clone(parent)))
            fork_job.start()
            self.assertFalse(clone_called.wait(.05))
        finally:
            release.set()
            parent_job.join(2)
        fork_job.join(2)
        self.assertTrue(clone_called.is_set())
        with backend.tool_client(child[0], "calc", lambda: sibling) as client:
            self.assertIs(client, sibling)
        with backend.tool_client(parent, "calc", lambda: replacement) as client:
            self.assertIs(client, replacement)

    def test_profile_separates_stdout_and_exit(self):
        backend = TCloneBackend((sys.executable,), "test")
        timing = {}
        command = ("-c", "import json,sys,time; print(json.dumps(sys.stdin.read()), flush=True); time.sleep(.10)")
        result = backend._profiled_exec(command, "sample", timing)
        self.assertEqual(json.loads(result), "sample")
        self.assertGreater(timing["stdout_eof_at_s"] - timing["stdout_line_at_s"], .08)
