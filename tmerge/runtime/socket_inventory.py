"""Check that resident socket descriptors belong to the private network namespace."""

from ipaddress import ip_address
import json
import os
from pathlib import Path
import subprocess
import sys


def require_private_container(inspect):
    host = inspect["HostConfig"]
    if (host["NetworkMode"] != "none" or host["IpcMode"] != "private"
            or host.get("PidMode") not in (None, "", "private")
            or host["Privileged"] or inspect["Mounts"]):
        raise PermissionError("Checkpoints require private IPC and PIDs, no networking, and no external mounts")


def audit_sockets(backend, checkpoint):
    with checkpoint.lock:
        inspect = backend.inspect(checkpoint)
        require_private_container(inspect)
        state = inspect["State"]
        init = state["Pid"]
        if type(init) is not int or init <= 0 or not state["Running"]:
            raise PermissionError("Socket audits require a resident container")
        host = Path("/proc")
        process = host / str(init)
        namespaces = process / "ns"
        pid_namespace = (namespaces / "pid").readlink()
        if pid_namespace == (host / "self" / "ns" / "pid").readlink():
            raise PermissionError("Cannot audit a container using the host PID namespace")
        with (namespaces / "net").open("rb") as namespace:
            fd = namespace.fileno()
            here, target = (host / "self" / "ns" / "net").stat(), os.fstat(fd)
            if (here.st_dev, here.st_ino) == (target.st_dev, target.st_ino):
                raise PermissionError("Cannot audit a container using the host network namespace")
            proc_fd = os.open(process / "root" / "proc", os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                proc = host / "self" / "fd" / str(proc_fd)
                if (proc / "1" / "ns" / "pid").readlink() != pid_namespace:
                    raise PermissionError("Unexpected process namespace in the container's procfs")
                validate_sockets(proc, anchor="1", unix_links=lambda: _socket_links(fd))
            finally:
                os.close(proc_fd)


def _socket_links(namespace_fd):
    helper = Path(__file__).with_name("unix_diag.py")
    result = subprocess.run(("nsenter", f"--net=/proc/self/fd/{namespace_fd}", sys.executable, "-I", str(helper)),
                            pass_fds=(namespace_fd,), capture_output=True, text=True, timeout=10, check=True)
    return {int(inode): links for inode, links in json.loads(result.stdout).items()}


def _address(field):
    address, _ = field.split(":")
    packed = b"".join(int(address[start:start + 8], 16).to_bytes(4, sys.byteorder)
                      for start in range(0, len(address), 8))
    address = ip_address(packed)
    return getattr(address, "ipv4_mapped", None) or address


def _inet_sockets(net, owned):
    permitted = set()
    connections = {}
    for table in ("tcp", "tcp6"):
        try:
            rows = (net / table).read_text().splitlines()[1:]
        except FileNotFoundError:
            continue
        for row in rows:
            fields = row.split()
            inode = int(fields[9])
            if inode not in owned:
                continue
            source, destination = map(_address, fields[1:3])
            if not all(address.is_loopback or address.is_unspecified for address in (source, destination)):
                continue
            if fields[3] == "0A":
                permitted.add(inode)
                continue
            local = source, int(fields[1].split(":")[1], 16)
            remote = destination, int(fields[2].split(":")[1], 16)
            connections.setdefault((local, remote), set()).add(inode)
    for (local, remote), inodes in connections.items():
        if (remote, local) not in connections or local == remote:
            raise PermissionError("A TCP socket peer is outside the audited container")
        permitted.update(inodes)
    return permitted


def _socket_owners(proc, namespace, pids):
    processes = ((proc / str(pid) for pid in pids) if pids is not None else
                 (process for process in proc.iterdir() if process.name.isdecimal()))
    sockets = set()
    for process in processes:
        for thread in (process / "task").iterdir():
            try:
                network = (thread / "ns" / "net").readlink()
            except FileNotFoundError:
                # An unreaped task has released its file descriptors and namespace.
                state = (thread / "stat").read_text().rpartition(")")[2].split()
                if state and state[0] in ("Z", "X"):
                    continue
                raise
            if network != namespace:
                raise PermissionError("A resident process uses a different network namespace")
            for descriptor in (thread / "fd").iterdir():
                target = str(descriptor.readlink())
                if target.startswith("socket:[") and target.endswith("]"):
                    sockets.add((process.name, descriptor.name, int(target[8:-1])))
    return sockets


def validate_sockets(proc, *, unix_links, anchor, pids=None):
    namespace = (proc / anchor / "ns" / "net").readlink()
    before = _socket_owners(proc, namespace, pids)
    required = {inode for _, _, inode in before}
    net = proc / anchor / "net"
    maybe_unix = required - _inet_sockets(net, required)
    if maybe_unix:
        unix = unix_links()
        if not maybe_unix <= unix.keys():
            raise PermissionError("A socket descriptor is outside the audited local socket inventory")
        # The kernel may allocate the accepted socket in the connector's
        # namespace even when the accepting process lives elsewhere.
        if any(linked not in maybe_unix for inode in maybe_unix for linked in unix[inode]):
            raise PermissionError("A UNIX socket peer is outside the audited container")
    if _socket_owners(proc, namespace, pids) != before:
        raise PermissionError("Socket ownership changed during the audit")
