"""Run early invalidation and session corrections in the native D4 harness."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import dataclass
from queue import SimpleQueue
from threading import Condition, Event
from time import sleep

from tmerge.runtime import lifecycle as critical_path
from tmerge.runtime.inference_handoff import DraftCancelled
from tmerge.runtime.publication_feed import PublicationFeed
from tmerge.runtime.replay import response_json


def replay_delay(duration, stop=None):
    if stop is None:
        sleep(duration)
    elif stop.wait(duration):
        raise DraftCancelled("The committed workspace superseded this model call")


@dataclass
class Candidate:
    observation: object
    reads: dict
    reply: object
    branch: str
    owner: object
    cursor: int
    lease: ExitStack | None = None
    staged_at: int | None = None
    lane: str | None = None
    started: float | None = None
    finished: float | None = None

    def close(self):
        if self.lease is not None:
            self.lease.close()


class StandbyReplica:
    """One background owner that applies the same ordered commit feed as redo."""

    def __init__(self, replay):
        self.replay, self.trace = replay, None
        self.worker = ThreadPoolExecutor(max_workers=1)
        self.owner = self.lease = None
        self.cursor = 0
        self.failures = []

    def submit(self, operation, *args):
        return self.worker.submit(critical_path.on_lane, self.trace, "standby", operation, *args)

    def update(self):
        return self.submit(self.refresh)

    def refresh(self):
        try:
            if self.lease is None:
                with ExitStack() as setup, critical_path.phase("workspace_setup"):
                    owner = setup.enter_context(self.replay.workspace.fork(self.replay.base))
                    if warm := getattr(self.replay.workspace, "warm", None):
                        warm(owner)
                    self.owner, self.lease = owner, setup.pop_all()
                self.cursor = 0
            self.cursor = self.replay.catch_up(self.owner, self.cursor)
        except Exception as error:
            self.failures.append(f"{type(error).__name__}: {error}")
            if self.lease is not None:
                failed = self.lease
                self.owner = self.lease = None
                failed.close()

    def claim(self, stop):
        def take():
            if stop.is_set():
                raise DraftCancelled("A newer edit superseded the standby claim")
            if self.lease is None:
                return None
            # The queued updates execute in commit order. Catch any commit
            # whose update was enqueued after this claim before handing it over.
            self.refresh()
            if stop.is_set():
                raise DraftCancelled("A newer edit superseded the standby claim")
            if self.lease is None:
                return None
            replica = self.owner, self.lease, self.cursor
            self.owner = self.lease = None
            self.update()
            return replica

        with critical_path.wait_for("standby"):
            return self.submit(take).result()

    def close(self):
        self.worker.shutdown(wait=True)
        if self.lease is not None:
            self.lease.close()


@dataclass
class RedoRequest:
    identity: object
    future: object
    cancel: Event
    lane: str


class RedoInference:
    """Give the model call and its disposable replay separate lifetimes."""

    def __init__(self, replay, *, park):
        self.replay, self.park = replay, park
        self.worker = ThreadPoolExecutor(max_workers=2)
        self.changed = Condition()
        self.generation = 0
        self.parked = None
        self.parked_receipt = None

    def wake(self):
        with self.changed:
            self.generation += 1
            self.changed.notify_all()

    def submit(self, observation, identity):
        cancel = Event()
        lane = f"{critical_path.current_lane()}:request"
        future = self.worker.submit(critical_path.on_lane, critical_path.current(), lane,
                                    self.replay.infer, observation, "redo", cancel)
        future.add_done_callback(lambda _: self.wake())
        return RedoRequest(identity, future, cancel, lane)

    def resolve(self, observation, identity, stop, retry, advance):
        borrowed = identity is not None and self.parked is not None and self.parked.identity == identity
        request = self.parked if borrowed else self.submit(observation, identity)
        try:
            if borrowed:
                retry["parked_reply_in_flight"] = not request.future.done()
            while not request.future.done():
                if stop.is_set():
                    raise DraftCancelled("The private redo was superseded")
                with self.changed:
                    generation = self.generation
                if advance is not None:
                    advance()
                with self.changed, critical_path.wait_for(request.lane):
                    self.changed.wait_for(lambda: stop.is_set() or request.future.done()
                                          or self.generation != generation)
            reply = request.future.result()
            if borrowed and not stop.is_set():
                retry["reused"] = True
                self.parked_receipt["reuses"] += 1
                self.parked_receipt["inflight_reuses"] += retry["parked_reply_in_flight"]
            return reply
        except DraftCancelled:
            if not borrowed and not request.future.done():
                if (self.park and self.parked is None and identity is not None
                        and retry.get("superseded_by_edit")):
                    self.parked = request
                    self.parked_receipt = {"request_digest": identity[1], "parked_s": self.replay.clock(),
                                          "reuses": 0, "inflight_reuses": 0}
                else:
                    request.cancel.set()
                    self.finish_request(request)
            raise
        except BaseException:
            if not borrowed:
                request.cancel.set()
                self.finish_request(request)
            raise

    @staticmethod
    def finish_request(request):
        try:
            request.future.result()
        except DraftCancelled:
            pass

    def finish(self):
        # An unused parked request still consumes its full model call.
        # Check any recording lookup error before completing the session.
        if self.parked is not None:
            self.finish_request(self.parked)

    def close(self):
        self.worker.shutdown(wait=True)


class EarlyReplay:
    """Keep one original draft and one cancelable redo, including after publication."""

    def __init__(self, workspace, fixture, head, draft, base, gate, clock, infer, *, early_invalidation=True,
                 park_superseded_redo=False, early_redo_tool_staging=False, recorded_digest=None):
        self.workspace, self.fixture = workspace, fixture
        self.head, self.draft, self.base = head, draft, base
        self.gate, self.clock, self.infer = gate, clock, infer
        self.early_invalidation = early_invalidation
        self.early_redo_tool_staging = early_redo_tool_staging
        self.recorded_digest = recorded_digest
        self.redo_inference = (RedoInference(self, park=park_superseded_redo)
                               if park_superseded_redo or early_redo_tool_staging else None)
        self.feed = PublicationFeed()
        self.events = SimpleQueue()
        self.replies = {}
        self.draft_cursor = 0
        self.profile = dict.fromkeys(("mirror_s", "mirror_commits", "publication_catch_up_s",
                                      "publication_recheck_s", "publication_apply_s"), 0)
        self.resources = ExitStack()
        self.publications = []
        self.redo_publication_spans = []
        self.retries = []
        self.published = None
        self.standby = None

    def start_standby(self):
        self.standby = StandbyReplica(self)
        self.standby.update().result()
        return self.standby.owner is not None

    def committed(self, writes, apply, *, human_edit=False):
        """Call after a native edit succeeds, while the authority still owns its gate."""
        self.feed.commit(writes, apply, human_edit=human_edit)
        if self.standby is not None:
            self.standby.update()
        if self.redo_inference is not None:
            self.redo_inference.wake()

    def wake(self):
        self.events.put(("commit", None))

    def human_done(self):
        self.events.put(("human-done", None))

    def make_candidate(self, owner, observation, branch, stop, cursor=0, retry=None, advance=None):
        reads = self.fixture.dependency_reads(observation)
        key = response_json(observation)
        if key in self.replies:
            reply = self.replies[key]
            if retry is not None:
                retry["reused"] = True
        else:
            if branch == "redo" and self.redo_inference is not None:
                digest = self.recorded_digest(observation) if self.recorded_digest is not None else None
                identity = (key, digest) if digest is not None else None
                reply = self.redo_inference.resolve(observation, identity, stop, retry, advance)
            else:
                reply = self.infer(observation, branch, stop)
            # Keep a completed reply even if the branch loses publication rights.
            self.replies[key] = reply
        if stop.is_set():
            raise DraftCancelled("The private branch was superseded")
        return Candidate(observation, reads, reply, branch, owner, cursor)

    def original(self, stop):
        started = self.clock()
        with critical_path.phase("native_tools"):
            observation = self.fixture.decision_observation(self.draft)
        self.events.put(("original-read", (observation, started, self.clock())))
        return self.make_candidate(self.draft, observation, "original", stop)

    def catch_up(self, owner, cursor, *, stop=None, disjoint_from=None, human_only=False):
        for commit in self.feed.since(cursor):
            if stop is not None and stop.is_set():
                raise DraftCancelled("A newer edit superseded catch-up")
            if human_only and not commit.human_edit:
                break
            if disjoint_from is not None and not disjoint_from.keys().isdisjoint(commit.writes):
                break
            with critical_path.phase("replayed_tools"):
                commit.apply(owner)
            cursor += 1
        return cursor

    def mirror_disjoint(self, reads):
        # Once the original read has completed, the inference worker uses
        # only the captured observation. The controller owns the draft's tools.
        if self.draft_cursor == self.feed.version:
            return
        began, before = self.clock(), self.draft_cursor
        self.draft_cursor = self.catch_up(self.draft, before, disjoint_from=reads)
        self.profile["mirror_s"] += self.clock() - began
        self.profile["mirror_commits"] += self.draft_cursor - before

    def redo(self, wanted, stop, retry):
        with ExitStack() as lease:
            replica = None
            cursor = 0
            if self.standby is not None:
                began = self.clock()
                replica = self.standby.claim(stop)
                retry["standby_wait_s"] = self.clock() - began
                retry["standby_claimed"] = replica is not None
            if replica is not None:
                owner, retained, cursor = replica
                lease.callback(retained.close)
                retry.update(fork_s=0., standby_cursor=cursor)
            else:
                started = self.clock()
                with critical_path.phase("workspace_setup"):
                    owner = lease.enter_context(self.workspace.fork(self.base))
                retry["fork_s"] = self.clock() - started
                if stop.is_set():
                    raise DraftCancelled("A newer edit superseded this fork")
                if warm := getattr(self.workspace, "warm", None):
                    with critical_path.phase("workspace_setup"):
                        warm(owner)
            started = self.clock()
            version = self.catch_up(owner, cursor, stop=stop)
            retry["replica_s"] = self.clock() - started
            with critical_path.phase("native_tools"):
                observation = self.fixture.decision_observation(owner)
            if self.fixture.dependency_reads(observation) != wanted:
                if (self.feed.current(wanted) == wanted and version == self.feed.version
                        and not stop.is_set()):
                    raise RuntimeError("The native replica disagreed with the committed footprint")
                raise DraftCancelled("The replica advanced to a newer input")
            def stage_edits():
                nonlocal version
                before = version
                started = self.clock()
                # Only this branch touches the replica. Model inference uses
                # the frozen observation while disjoint committed edits replay.
                version = self.catch_up(owner, version, stop=stop, disjoint_from=wanted, human_only=True)
                if version != before:
                    retry["staged_commits"] = retry.get("staged_commits", 0) + version - before
                    retry["staged_tools_s"] = retry.get("staged_tools_s", 0.) + self.clock() - started

            advance = stage_edits if self.early_redo_tool_staging else None
            candidate = self.make_candidate(owner, observation, "redo", stop, version, retry, advance)
            candidate.cursor = version
            candidate.lease = lease.pop_all()
            self.resources.callback(candidate.close)
            return candidate

    def try_publish(self, candidate):
        if candidate.owner is self.head:
            raise RuntimeError("Publication must stage its writes away from the human's head")
        began = self.clock()
        candidate.cursor = self.catch_up(candidate.owner, candidate.cursor)
        self.profile["publication_catch_up_s"] += self.clock() - began
        if candidate.cursor != self.feed.version or candidate.reads != self.feed.current(candidate.reads):
            return False
        writes = self.fixture.result_writes(candidate.reply)
        if candidate.staged_at != candidate.cursor:
            began = self.clock()
            with critical_path.phase("validation"):
                observed = self.fixture.decision_observation(candidate.owner)
            self.profile["publication_recheck_s"] += self.clock() - began
            if response_json(observed) != response_json(candidate.observation):
                raise RuntimeError("The staged head disagreed with the committed footprint")
            began = self.clock()
            with critical_path.phase("publication"):
                self.fixture.apply(candidate.owner, candidate.reply)
            self.profile["publication_apply_s"] += self.clock() - began
            candidate.staged_at = candidate.cursor
        if not self.gate.acquire(blocking=False):
            return False
        try:
            if candidate.cursor != self.feed.version:
                return False
            with critical_path.phase("publication"):
                self.head = candidate.owner
                self.publications.append({"published_s": self.clock(), "branch": candidate.branch})
                self.committed(writes, lambda owner: self.fixture.apply(owner, candidate.reply))
            if candidate.lane is not None:
                critical_path.record(candidate.started, candidate.finished, "selected-candidate", candidate.lane)
            return True
        finally:
            self.gate.release()

    def close(self):
        try:
            if self.redo_inference is not None:
                self.redo_inference.close()
            if self.standby is not None:
                self.standby.close()
        finally:
            self.resources.close()

    def stop_redo(self, active_redo, *, superseded=False):
        _, stop, retry = active_redo
        if superseded and self.redo_inference is not None:
            retry["superseded_by_edit"] = True
        stop.set()
        if self.redo_inference is not None:
            self.redo_inference.wake()

    def run(self):
        original_stop = Event()
        active_redo = None
        original_reads = original_candidate = candidate = None
        read_start = read_end = None
        waiting_original, human_finished = True, False

        trace = critical_path.current()

        def submit(pool, kind, operation, *args):
            lane = "original" if kind == "original-done" else f"redo:{len(self.retries)}"

            def run():
                started = trace.start + self.clock() if trace is not None else None
                candidate = operation(*args)
                if trace is not None:
                    candidate.lane = lane
                    candidate.started, candidate.finished = started, trace.start + self.clock()
                return candidate

            job = pool.submit(critical_path.on_lane, trace, lane, run) if trace is not None else pool.submit(operation, *args)
            job.add_done_callback(lambda complete: self.events.put((kind, (complete, lane))))

        with ThreadPoolExecutor(max_workers=2) as pool:
            submit(pool, "original-done", self.original, original_stop)
            try:
                while True:
                    dependency = None
                    with critical_path.wait_for(lambda: dependency):
                        kind, data = self.events.get()
                        if kind in ("commit", "human-done"):
                            dependency = "human"
                        elif kind == "original-read":
                            dependency = "original"
                        elif kind in ("original-done", "redo-done"):
                            data, dependency = data
                    if kind == "original-read":
                        observation, read_start, read_end = data
                        original_reads = self.fixture.dependency_reads(observation)
                    elif kind == "human-done":
                        human_finished = True
                    elif kind in ("original-done", "redo-done"):
                        if kind == "original-done":
                            waiting_original = False
                        else:
                            active_redo = None
                        try:
                            ready = data.result()
                        except DraftCancelled:
                            ready = None
                        if kind == "original-done":
                            original_candidate = ready
                            if ready is not None:
                                ready.cursor = self.draft_cursor
                        if ready is not None and ready.reads == self.feed.current(ready.reads):
                            if candidate is not None:
                                candidate.close()
                            candidate = ready
                        elif ready is not None:
                            ready.close()
                    if original_reads is None:
                        continue
                    # Keep the draft current while its model call is in flight.
                    # At publication, its native observation is checked again.
                    if waiting_original and self.published is None:
                        self.mirror_disjoint(original_reads)
                    wanted = self.feed.current(original_reads)
                    if active_redo is not None and active_redo[0] != wanted:
                        self.stop_redo(active_redo, superseded=True)
                    if candidate is not None and candidate.reads != wanted:
                        candidate.close()
                        candidate = None
                    if self.published is not None and self.published.reads == wanted:
                        if candidate is not None:
                            candidate.close()
                        candidate = None
                        if human_finished:
                            break
                        continue
                    if (candidate is None and self.published is None and original_candidate is not None
                            and original_candidate.reads == wanted):
                        candidate = original_candidate
                    published = False
                    if candidate is not None:
                        began = self.clock()
                        published = self.try_publish(candidate)
                        if candidate.branch == "redo":
                            self.redo_publication_spans.append((began, self.clock()))
                    if published:
                        retired = self.published
                        self.published, candidate = candidate, None
                        if self.published.branch == "redo" and waiting_original:
                            original_stop.set()
                        if retired is not None:
                            retired.close()
                        if human_finished:
                            break
                        self.wake()
                        continue
                    can_redo = not waiting_original or (self.early_invalidation and wanted != original_reads)
                    if candidate is None and active_redo is None and can_redo:
                        retry = {"started_s": self.clock(), "correction": self.published is not None, "reused": False}
                        self.retries.append(retry)
                        stop = Event()
                        active_redo = wanted, stop, retry
                        submit(pool, "redo-done", self.redo, wanted, stop, retry)
            finally:
                original_stop.set()
                if active_redo is not None:
                    self.stop_redo(active_redo)
        if self.redo_inference is not None:
            self.redo_inference.finish()
        return read_start, read_end
