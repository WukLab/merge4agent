from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from subprocess import TimeoutExpired
from tempfile import TemporaryDirectory
from threading import Event
import unittest
from unittest.mock import Mock, call, patch

from . import worker
from .backends import Checkpoint, TCloneBackend


class TCloneCloneFailureTest(unittest.TestCase):
    def test_failed_worker_request_cannot_be_forked(self):
        backend = TCloneBackend(["podman"], "fixture")
        original = Checkpoint("root")
        with patch.object(backend, "_run", side_effect=TimeoutError("stalled")):
            with self.assertRaises(TimeoutError):
                backend.call(original, "read")
        with patch.object(backend, "_run") as command:
            with self.assertRaisesRegex(RuntimeError, "unresolved worker request"):
                backend.clone(original)
            command.assert_not_called()

    def test_failed_restore_clone_releases_the_unpublished_name(self):
        backend = TCloneBackend(["podman"], "fixture")
        restored = Checkpoint("restored", restored=True)
        failure = RuntimeError("rolling back unpublished clone transaction: clone 0 is not running before publication")
        with patch.object(backend, "_run", side_effect=[failure, ""]) as command:
            with self.assertRaisesRegex(RuntimeError, "not running before publication"):
                backend.clone(restored, persistent=True)
        first, removal = (call.args for call in command.call_args_list)
        self.assertEqual(first[:5], ("container", "clone", "--live", "--persistent=sync", "--name"))
        self.assertEqual(removal, ("rm", "-f", "--time", "0", "--ignore", first[5]))
        self.assertEqual(backend.containers, [])

    def test_clone_timeout_keeps_the_original_error_if_cleanup_fails(self):
        backend = TCloneBackend(["podman"], "fixture")
        failure = TimeoutExpired("clone", 1)
        with (patch.object(backend, "_run", side_effect=[failure, RuntimeError("cleanup failed")]),
              self.assertRaises(TimeoutExpired) as raised):
            backend.clone(Checkpoint("root"))
        self.assertIs(raised.exception, failure)
        self.assertIn("cleanup failed", raised.exception.__notes__[0])
        self.assertEqual(len(backend.containers), 1)


class MailboxTest(unittest.TestCase):
    def test_timed_out_reply_cannot_acknowledge_the_next_request(self):
        allow_reply, late_reply = Event(), Event()
        send = worker.send

        def delay_first_reply(path, value):
            if value != ["ok", 1]:
                return send(path, value)
            if not allow_reply.wait(timeout=5):
                raise AssertionError("Timed out waiting for the test to release the reply")
            try:
                send(path, value)
            finally:
                late_reply.set()

        with ThreadPoolExecutor(max_workers=1) as pool, patch.object(worker, "send", delay_first_reply):
            with TemporaryDirectory() as directory:
                mailbox = Path(directory)
                serving = pool.submit(worker.serve, mailbox)
                try:
                    with self.assertRaises(TimeoutError):
                        worker.request(mailbox, "add", 1, timeout=0.1)
                finally:
                    allow_reply.set()
                self.assertTrue(late_reply.wait(timeout=5))
                self.assertEqual(worker.request(mailbox, "add", 2), 3)
            serving.result(timeout=5)








class TCloneBackendTest(unittest.TestCase):


    def test_tclone_fanout_removes_all_siblings_if_one_fails_verification(self):
        backend = TCloneBackend(["podman"], "fixture")
        source = Checkpoint("source")
        with (patch.object(backend, "_run") as run,
              patch.object(backend, "verify_parent", side_effect=[None, ValueError("wrong source")]) as verify,
              self.assertRaisesRegex(ValueError, "wrong source")):
            backend.clone_many(source, 2, verify=True)
        launch, first, second = run.call_args_list
        self.assertEqual(launch.args[:6], ("container", "clone", "--live", "--copies", "2", "--name"))
        prefix = launch.args[6]
        self.assertEqual(launch.args[7], "source")
        self.assertEqual([check.args[0].name for check in verify.call_args_list],
                         [f"{prefix}-0", f"{prefix}-1"])
        self.assertEqual([remove.args[-1] for remove in (first, second)], [f"{prefix}-0", f"{prefix}-1"])
        self.assertEqual(backend.containers, [])

    def test_host_process_sample_stays_in_the_checkpoint_namespace(self):
        backend = TCloneBackend(["podman"], "fixture")
        checkpoint = Checkpoint("source")
        members = (Path("/proc/12"), Path("/proc/23"), Path("/proc/34"), Path("/proc/45"))
        namespaces = {"/proc/self/ns/pid": "pid:[1]", "/proc/12/ns/pid": "pid:[2]",
                      "/proc/23/ns/pid": "pid:[2]", "/proc/34/ns/pid": "pid:[3]"}

        def readlink(path):
            if str(path) not in namespaces:
                raise FileNotFoundError(str(path))
            return namespaces[str(path)]

        with (patch.object(backend, "inspect", return_value={"State": {"Pid": 12}}),
              patch("tmerge.runtime.backends.Path.iterdir", return_value=members),
              patch("tmerge.runtime.backends.os.readlink", side_effect=readlink)):
            self.assertEqual(backend.host_pids(checkpoint), (12, 23))
            namespaces["/proc/self/ns/pid"] = "pid:[2]"
            with self.assertRaisesRegex(RuntimeError, "private PID namespace"):
                backend.host_pids(checkpoint)

    def test_forking_a_restored_container_uses_a_new_durable_snapshot(self):
        commands = []
        backend = TCloneBackend(["podman"], "fixture")
        backend._run = lambda *args: commands.append(args)
        child = backend.clone(Checkpoint("restored-source", restored=True))
        snapshot, restore, discard = commands
        self.assertEqual(snapshot[:5], ("container", "clone", "--live", "--persistent=sync", "--name"))
        self.assertEqual(snapshot[-1], "restored-source")
        self.assertEqual(restore, ("container", "tfork-restore", "--name", child.name, snapshot[-2]))
        self.assertEqual(discard, ("rm", "-f", "--time", "0", "--ignore", snapshot[-2]))
        self.assertEqual(backend.containers, [child.name])
        self.assertTrue(child.restored)


    def test_restored_fork_verifies_both_links_and_cleans_up_a_mismatch(self):
        source = Checkpoint("restored-source", restored=True)
        backend = TCloneBackend(["podman"], "fixture")
        backend._run = Mock()
        with patch.object(backend, "verify_parent", side_effect=[None, RuntimeError("bad restore")]) as verify:
            with self.assertRaisesRegex(RuntimeError, "bad restore"):
                backend.clone(source, verify=True)
        (staging, parent), (restored, restore_parent) = (entry.args for entry in verify.call_args_list)
        self.assertEqual((parent, restore_parent), (source, staging))
        self.assertTrue(restored.restored)
        self.assertEqual(backend.containers, [])
