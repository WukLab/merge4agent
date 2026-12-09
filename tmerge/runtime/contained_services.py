"""Run cooperating application services in the same offline checkpoint."""

from base64 import b64encode
from dataclasses import dataclass
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
from time import monotonic, sleep
from urllib.parse import urlsplit

from .replay import response_json, run_segmented_trace


DRIVER = ("/usr/bin/python3", "-m", "tmerge.runtime.contained_services")
MAX_BODY = 1024 * 1024


@dataclass(frozen=True)
class LocalEndpoint:
    port: int
    path: str
    method: str

    def __post_init__(self):
        if type(self.port) is not int or self.port not in range(1, 65536):
            raise ValueError("Expected a port in the private loopback namespace")
        parsed = urlsplit(self.path)
        if not self.path.startswith("/") or parsed.netloc or parsed.scheme or parsed.fragment:
            raise ValueError("Expected a fixed local request path")
        if self.method not in ("GET", "HEAD", "POST", "PUT", "PATCH", "DELETE"):
            raise ValueError("Unsupported local service method")


class ManagedServices:
    """Launch operator-specified services and route only registered tool calls."""

    def __init__(self, commands, endpoints):
        commands = tuple(commands)
        if not commands or any(not isinstance(command, (list, tuple)) or not command or
                               any(not isinstance(arg, str) for arg in command) for command in commands):
            raise ValueError("Expected nonempty service commands")
        self.commands = tuple(tuple(command) for command in commands)
        self.endpoints = dict(endpoints)

    @classmethod
    def from_file(cls, path):
        if path is None:
            return None
        return cls.from_config(json.loads(Path(path).read_text()))

    @classmethod
    def from_config(cls, config):
        return cls(config["commands"], {name: LocalEndpoint(**attrs) for name, attrs in config["endpoints"].items()})

    def start_command(self, application=None):
        commands = self.commands if application is None else (*self.commands, application)
        return (*DRIVER, "supervise", response_json(commands))

    def wait(self, backend, checkpoint):
        bring_up_loopback(backend, checkpoint)
        ports = sorted({endpoint.port for endpoint in self.endpoints.values()})
        backend.exec(checkpoint, *DRIVER, "ready", response_json(ports))

    def call(self, backend, checkpoint, call):
        if call.name != "service-request":
            raise ValueError("Expected a service-request tool")
        if len(call.args) != 2 or not isinstance(call.args[0], str):
            raise ValueError("Expected a registered service endpoint and a payload")
        name, payload = call.args
        if name not in self.endpoints:
            raise PermissionError("The service endpoint is outside the operator's catalog")
        endpoint = self.endpoints[name]
        output = backend.exec(checkpoint, *DRIVER, "request",
                              stdin=response_json((endpoint.port, endpoint.path, endpoint.method, payload)))
        return json.loads(output)

    def trace(self, execute):
        def run(owner, calls, expected=None):
            return run_segmented_trace(calls, expected, lambda call: call.name == "service-request",
                                       lambda call: self.call(owner.backend, owner.checkpoint, call),
                                       lambda batch, wanted: execute(owner, batch, wanted))
        return run


def supervise(commands):
    processes = []
    try:
        for command in commands:
            processes.append(subprocess.Popen(command))
        while all(process.poll() is None for process in processes):
            sleep(0.05)
        raise RuntimeError("An application or managed service exited")
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
        for process in processes:
            try:
                process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def bring_up_loopback(backend, checkpoint):
    """TClone restores listeners into a fresh namespace with loopback down."""
    inspect = backend.inspect(checkpoint)
    pid = inspect["State"]["Pid"]
    if inspect["HostConfig"]["NetworkMode"] != "none" or type(pid) is not int or pid <= 0:
        raise PermissionError("The checkpoint has no verified offline network namespace")
    with open(f"/proc/{pid}/ns/net", "rb") as namespace:
        descriptor = namespace.fileno()
        here, there = os.stat("/proc/self/ns/net"), os.fstat(descriptor)
        if (here.st_dev, here.st_ino) == (there.st_dev, there.st_ino):
            raise PermissionError("Refusing to change a loopback interface in the host namespace")
        command = ("nsenter", f"--net=/proc/self/fd/{descriptor}", "ip")
        options = {"check": True, "capture_output": True, "text": True, "timeout": 10, "pass_fds": (descriptor,)}
        links = json.loads(subprocess.run((*command, "-j", "link", "show"), **options).stdout)
        if {entry["ifname"] for entry in links} != {"lo"}:
            raise PermissionError("A managed service namespace must contain only loopback")
        if "UP" not in links[0]["flags"]:
            subprocess.run((*command, "link", "set", "dev", "lo", "up"), **options)


def wait_for_ports(ports):
    until = monotonic() + 20
    for port in ports:
        while True:
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                    break
            except OSError:
                if monotonic() >= until:
                    raise RuntimeError(f"A managed service did not listen on port {port}") from None
                sleep(0.05)


def request(port, path, method, payload):
    endpoint = LocalEndpoint(port, path, method)
    data = None
    if endpoint.method in ("GET", "HEAD"):
        if payload is not None:
            raise ValueError("Read requests require a null payload")
    else:
        data = response_json(payload).encode()
        if len(data) > MAX_BODY:
            raise ValueError("The service payload exceeds the size limit")
    connection = HTTPConnection("127.0.0.1", endpoint.port, timeout=10)
    try:
        connection.request(endpoint.method, endpoint.path, body=data,
                           headers={"Content-Type": "application/json", "Connection": "close"})
        with connection.getresponse() as result:
            body = result.read(MAX_BODY + 1)
            if len(body) > MAX_BODY:
                raise ValueError("The service response exceeds the size limit")
            return {"status": result.status, "content_type": result.getheader("Content-Type"),
                    "etag": result.getheader("ETag"), "body_base64": b64encode(body).decode("ascii")}
    finally:
        connection.close()


def main():
    action = sys.argv[1]
    if action == "supervise":
        supervise(json.loads(sys.argv[2]))
    elif action == "ready":
        wait_for_ports(json.loads(sys.argv[2]))
    elif action == "request":
        print(response_json(request(*json.load(sys.stdin))))
    else:
        raise ValueError("Unknown contained service command")


if __name__ == "__main__":
    main()
