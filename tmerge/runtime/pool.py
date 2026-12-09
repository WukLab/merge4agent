"""Bounded, single-use reservations from an immutable ready source."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from time import perf_counter


@contextmanager
def allocate_ready(workspace, source, count):
    if count == 1:
        with workspace.fork(source) as owner:
            yield (owner,)
    else:
        with workspace.siblings(source, count) as owners:
            yield owners


class WarmPool:
    def __init__(self, workspace, source, count=2, *, allocate=None):
        self.spent = False
        started = perf_counter()
        with ExitStack() as starting:
            ready = allocate_ready(workspace, source, count) if allocate is None else allocate()
            self.owners = starting.enter_context(ready)
            if warm := getattr(workspace, "warm", None):
                for owner in self.owners:
                    warm(owner)
            self.scopes = starting.pop_all()
        self.fill_s = perf_counter() - started
        self.ready = perf_counter()
        self.paths = ()
        try:
            names = [workspace.checkpoint(owner).name for owner in self.owners]
            locations = workspace.backend._run("inspect", "--format", "{{.State.Pid}}", *names).split()
            if len(locations) == len(names):
                self.paths = tuple(self.cgroup(pid) for pid in locations)
        except (OSError, ValueError, RuntimeError, StopIteration):
            pass
        self.initial = self.counters()

    @staticmethod
    def cgroup(pid):
        lines = (Path("/proc") / pid / "cgroup").read_text().splitlines()
        location = next(line[3:] for line in lines if line.startswith("0::") and line != "0::/")
        return Path("/sys/fs/cgroup") / location.lstrip("/")

    def counters(self):
        if not self.paths:
            return None
        try:
            memory = sum(int((path / "memory.current").read_text()) for path in self.paths)
            cpu = sum(int(dict(line.split() for line in (path / "cpu.stat").read_text().splitlines())["usage_usec"])
                      for path in self.paths)
            return memory, cpu
        except (OSError, ValueError, KeyError):
            return None

    def metrics(self):
        idle = perf_counter() - self.ready
        final = self.counters()
        memory = cpu = None
        if self.initial is not None and final is not None:
            memory = (self.initial[0] + final[0]) / 2e9 * idle
            cpu = (final[1] - self.initial[1]) / 1e6
        return {"pool_fill_s": self.fill_s, "pool_idle_s": idle, "pool_idle_memory_gb_s": memory,
                "pool_idle_cpu_s": cpu}

    @contextmanager
    def take(self):
        if self.spent:
            raise RuntimeError("A warm reservation can be used once")
        self.spent = True
        try:
            yield self.owners
        finally:
            self.close()

    def close(self):
        self.scopes.close()


@dataclass
class PublicationFork:
    """One single-use reservation owned by exactly one sealed source."""

    source: object
    event: dict
    scope: ExitStack = field(default_factory=ExitStack)
    future: object = None

    def take(self, scope, clock):
        if "acquire_s" in self.event:
            raise RuntimeError("A publication fork can be used once")
        self.event["acquire_s"] = clock()
        self.event["ready_at_acquire"] = self.future.done()
        try:
            child = self.future.result()
        finally:
            self.event["acquired_s"] = clock()
        scope.callback(self.scope.pop_all().close)
        return child


class PublicationForkPool:
    """Prepare copies of immutable candidates without running any task work."""

    def __init__(self, workspace, stack, clock, size):
        self.workspace = workspace
        self.clock = clock
        self.forks = []
        self.workers = ThreadPoolExecutor(max_workers=size)
        # The workers must finish before the reservations or their source
        # workspaces can be retired.
        stack.callback(self.close)

    def reserve(self, source, *, role, source_lane):
        event = {"role": role, "source_lane": source_lane, "refill_requested_s": self.clock()}
        fork = PublicationFork(source, event)
        self.forks.append(fork)
        fork.future = self.workers.submit(self.fill, fork)
        return fork

    def fill(self, fork):
        fork.event["refill_started_s"] = self.clock()
        try:
            return fork.scope.enter_context(self.workspace.fork(fork.source))
        finally:
            fork.event["refill_finished_s"] = self.clock()

    def for_head(self, source):
        return next((fork for fork in self.forks if fork.source is source
                     and fork.event["role"] == "next-head" and "acquire_s" not in fork.event), None)

    def close(self):
        self.workers.shutdown(wait=True, cancel_futures=True)
        for fork in self.forks:
            fork.scope.close()

    def events(self):
        return [fork.event for fork in self.forks]
