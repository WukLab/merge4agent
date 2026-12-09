"""Run one bounded, noninteractive shell call inside a workspace container."""

import ctypes
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory, TemporaryFile
from time import monotonic, sleep


OUTPUT_LIMIT = 12_000
FILE_LIMIT = 8 * 1024 * 1024
TIMEOUT = 20
AGENT_UID = 65532
PR_SET_CHILD_SUBREAPER = 36


def summarize(stream):
    stream.seek(0)
    data = stream.read()
    return {
        "text": data[:OUTPUT_LIMIT].decode("utf-8", errors="replace"),
        "size": len(data),
        "sha256": sha256(data).hexdigest(),
    }


def require_quiescent():
    for status in Path("/proc").glob("[0-9]*/status"):
        try:
            fields = status.read_text(errors="replace").splitlines()
        except (FileNotFoundError, ProcessLookupError):
            continue
        if any(line.startswith("Uid:") and int(line.split()[1]) == AGENT_UID for line in fields):
            raise RuntimeError("An agent process survived the tool boundary")


def reap_descendants():
    # Linux reparents double-forked processes to this tool's subreaper.
    pid = os.getpid()
    children = Path(f"/proc/{pid}/task/{pid}/children")
    reaped = 0
    deadline = monotonic() + 3
    while monotonic() < deadline:
        pids = tuple(map(int, children.read_text().split()))
        if not pids:
            return reaped
        for child in pids:
            try:
                os.kill(child, signal.SIGKILL)
            except ProcessLookupError:
                pass
            waited, _ = os.waitpid(child, os.WNOHANG)
            reaped += bool(waited)
        sleep(.005)
    raise RuntimeError("A shell descendant survived termination")


def run(command, *, profile=None):
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0):
        raise OSError(ctypes.get_errno(), "Could not supervise shell descendants")
    resource.setrlimit(resource.RLIMIT_FSIZE, (FILE_LIMIT, FILE_LIMIT))
    with TemporaryFile() as stdout, TemporaryFile() as stderr:
        shell = ("bash", "--noprofile", "--norc", "-c", command)
        process = subprocess.Popen(
            shell if profile is None else profile(shell),
            cwd="/app", stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr,
            start_new_session=True,
        )
        timed_out = False
        try:
            process.wait(timeout=TIMEOUT)
        except subprocess.TimeoutExpired:
            timed_out = True
        finally:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait()
        reaped = reap_descendants()
        return {"exit_code": process.returncode, "timed_out": timed_out,
                "stdout": summarize(stdout), "stderr": summarize(stderr),
                "reaped_descendants": reaped}


if __name__ == "__main__":
    if sys.argv[1:] == ["check-quiescent"]:
        require_quiescent()
    elif sys.argv[1:] == ["observe-paths"]:
        command = sys.stdin.read()
        # The audited image installs this sibling module. The traced program
        # still runs with the normal workspace UID, supervisor and limits.
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        from path_observer import MAX_TRACE_BYTES, observations, snapshot, traced_command

        with TemporaryDirectory(prefix="tmerge-path-observer-") as directory:
            trace = Path(directory) / "trace"
            before = snapshot()
            result = run(command, profile=lambda shell: traced_command(shell, trace))
            with trace.open("rb") as stream:
                data = stream.read(MAX_TRACE_BYTES + 1)
            result["path_observation"] = observations(data[:MAX_TRACE_BYTES].decode(errors="replace"), before,
                                                      snapshot())
            result["path_observation"]["truncated"] = len(data) >= MAX_TRACE_BYTES
        print(json.dumps(result, allow_nan=False))
    else:
        print(json.dumps(run(sys.stdin.read()), allow_nan=False))
