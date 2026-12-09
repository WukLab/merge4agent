"""Run client sessions on private branches and publish validated tool traces."""

from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import ExitStack, closing, contextmanager, nullcontext
from itertools import chain
import json
from threading import Condition, Event
from time import perf_counter

from tmerge.gateway import Status
from tmerge.runtime.lifecycle import mark, span
from tmerge.runtime.replay import ReplayCoordinator, ToolCall, ToolRejected, response_json
from tmerge.harness.protocol import HandoffNotNeeded

def checked_publication(publication):
    if publication.status is not Status.COMMITTED:
        raise RuntimeError(f"Task publication failed: {publication.status.value}")
    return {"method": publication.method, "timings": publication.timings}


class PreparedHandoff:
    """Keep the client idle until authority acquisition succeeds."""

    def __init__(self):
        self.ready = Event()
        self.invoke = None

    def wait_ready(self):
        self.ready.wait()
        if self.invoke is None:
            raise HandoffNotNeeded("Commercial handoff workspace was not acquired")

    def __call__(self, call):
        self.wait_ready()
        return self.invoke(call)


@contextmanager
def start_handoff(handoff, task, overlap):
    if not overlap:
        yield lambda invoke: handoff(task, invoke)
        return
    gate = PreparedHandoff()
    with ThreadPoolExecutor(max_workers=1) as launcher:
        result = launcher.submit(handoff, task, gate)

        def finish(invoke):
            gate.invoke = invoke
            gate.ready.set()
            return result.result()

        try:
            yield finish
        finally:
            # Failed acquisition releases a waiting client without a prompt or tool.
            gate.ready.set()


class IncompletePublication(RuntimeError):
    """Recovery exhausted its completion paths before all tasks published."""

    def __init__(self, details):
        self.details = details
        super().__init__("A task did not complete and publish after recovery")


def replay(workspace, root, run, tasks, scope, prepared=None, *, observe=None, resume=None, recorded_first=None,
           retry_run=None, handoff=None, invalidation=None,
           handoff_trace=None, overlap_startup=False, handoff_fallback=None,
           defer_handoff=False, recover_native=None, read_handoff=False):
    def fork(owner):
        if handoff_trace is None:
            return workspace.fork(owner)
        return workspace.fork(owner, handoff_trace=handoff_trace)

    def check(owner):
        if handoff_trace is None:
            workspace.require_quiescent(owner)
        else:
            workspace.require_quiescent(owner, handoff_trace=handoff_trace)

    authority = scope.enter_context(closing(ReplayCoordinator(
        root, fork=fork, execute=workspace.execute, observe=None,
    )))
    started = perf_counter()
    fork_siblings = workspace.siblings if prepared is None else lambda _root, _scopes: prepared
    attempts = scope.enter_context(authority.begin_siblings(
        len(tasks), fork_siblings=fork_siblings, merge_policy="replay",
    ))
    fork_s = perf_counter() - started

    def invoke(task, attempt, stage, call):
        if observe is None:
            return authority.call(attempt, call)
        return observe(attempt.draft, task, stage, call, lambda: authority.call(attempt, call))

    run_fresh = run if retry_run is None else retry_run
    draft_events = Condition() if defer_handoff or read_handoff else None
    sealed = set()

    def launch(task, attempt, trail):
        def call(request):
            reply = invoke(task, attempt, "draft", request)
            if resume is not None or handoff is not None:
                recorded = (request, response_json(reply))
                if draft_events is None:
                    trail.append(recorded)
                else:
                    with draft_events:
                        trail.append(recorded)
                        draft_events.notify_all()
            return reply

        try:
            return run(task, call)
        finally:
            if draft_events is not None:
                with draft_events:
                    sealed.add(task.name)
                    draft_events.notify_all()

    def validate_live_draft(task, job, trail, boundary):
        """Validate the live peer's completed receipts on the promoted head."""
        entry = {"handoff_boundary_receipts": boundary} if read_handoff else {}

        def divergence(call, index, *, refused=False):
            details = {**entry, "deferred_divergence_tool": call.name, "deferred_divergence_index": index}
            if refused:
                details["deferred_validation_refused"] = True
            if read_handoff:
                details["read_handoff_route"] = "online-at-publication" if index < boundary else "online-after-publication"
            return None, details

        with authority.begin(merge_policy="replay") as validation:
            index = 0
            while True:
                with draft_events:
                    draft_events.wait_for(lambda: index < len(trail) or task.name in sealed)
                    if index == len(trail):
                        break
                    call, original = trail[index]
                try:
                    current = invoke(task, validation, "deferred-validation", call)
                except ToolRejected:
                    return divergence(call, index, refused=True)
                if response_json(current) != original:
                    return divergence(call, index)
                index += 1
            if not job.result()["completed"]:
                return None, {**entry, "deferred_draft_incomplete": True,
                              **({"read_handoff_route": "recovery"} if read_handoff else {})}
            check(validation.draft)
            published = checked_publication(authority.finish(validation))
            return published, {**entry, "deferred_whole_draft": True,
                               **({"read_handoff_route": "validated-whole-draft"} if read_handoff else {}),
                               "replayed_tool_calls": sum(call.name != "done" for call, _ in trail)}

    def continue_attempt(task, draft, trail, index, *, recovery=False):
        session = draft.get("resume_session_id")
        if not session or not trail or (not recovery and (index is None or not 0 <= index < len(trail))):
            return None
        # Re-execute the prefix on a new private view of the authority's head.
        # A failed continuation releases this view before any fresh retry.
        with authority.begin(merge_policy="replay") as retry:
            candidates = trail if recovery else trail[:index + 1]
            for number, (call, expected) in enumerate(candidates):
                try:
                    reply = invoke(task, retry, "retry-prefix", call)
                except ToolRejected:
                    return None
                equal = response_json(reply) == expected
                if recovery and not equal:
                    break
                if not recovery and equal != (number < index):
                    return None
            cut = {"session_id": session, "call_index": number, "expected": json.loads(expected),
                   "observation": reply}
            outcome = resume(task, lambda call: invoke(task, retry, "retry", call), cut)
            if outcome.get("resume_unavailable"):
                return None
            outcome = {**outcome, "resumed_at_divergence": True, "matched_prefix_calls": index}
            if not outcome["completed"]:
                return outcome, None
            workspace.require_quiescent(retry.draft)
            return outcome, authority.finish(retry)

    with ThreadPoolExecutor(max_workers=len(tasks)) as workers, ExitStack() as startup:
        drafts = {}
        for task, attempt in zip(tasks, attempts, strict=True):
            trail = []
            drafts[workers.submit(launch, task, attempt, trail)] = task, attempt, trail
        completed = as_completed(drafts)
        if recorded_first is not None:
            leader, = [future for future, (task, _, _) in drafts.items() if task.name == recorded_first]
            completed = chain((leader,), as_completed(future for future in drafts if future is not leader))
        records = {}
        first = None
        online = {}
        for finished in completed:
            task, attempt, trail = drafts[finished]
            draft = finished.result()
            metric = "model_turns" if "model_turns" in draft else "calls"
            reused = "reused_model_turns" if metric == "model_turns" else "reused_model_calls"
            details = {"draft": draft, reused: 0}
            records[task.name] = details
            if not draft["completed"]:
                continue
            mark(handoff_trace, "draft_result_available", task=task.name)
            prepared_client = None
            if read_handoff and first is None and handoff is not None and invalidation is not None:
                peer_task, = (other for other, _, _ in drafts.values() if other.name != task.name)
                hint = invalidation(task, peer_task)
                if hint.get("observed_overlap"):
                    # Only the idle CLI starts here. Its workspace gate also
                    # withholds the model query until after exact validation.
                    prepared_client = startup.enter_context(start_handoff(handoff, peer_task, True))
            mark(handoff_trace, "draft_done", task=task.name)
            with span(handoff_trace, "workspace_close_check"):
                check(attempt.draft)
            workspace.replay_mismatch = None
            with span(handoff_trace, "publication"):
                publication = authority.finish(attempt)
            if publication.status is Status.CONFLICT:
                details["conflict"] = {"call": publication.mismatch, "timings": publication.timings,
                                           "observation": workspace.replay_mismatch}
                continued = continue_attempt(task, draft, trail, publication.mismatch) if resume is not None else None
                if continued is not None:
                    details["retry"], publication = continued
                    if publication is None:
                        continue
                    if publication.status is Status.COMMITTED:
                        details["retained_model_turns"] = continued[0].get("retained_model_turns", 0)
                        details["reused_model_turns"] = details["retained_model_turns"]
                else:
                    if resume is not None:
                        details["resume_unavailable"] = True
                    with authority.begin(merge_policy="replay") as retry:
                        details["retry"] = run_fresh(task, lambda call: invoke(task, retry, "retry", call))
                        if not details["retry"]["completed"]:
                            continue
                        workspace.require_quiescent(retry.draft)
                        publication = authority.finish(retry)
            elif first is not None and publication.status is Status.COMMITTED:
                details[reused] = draft[metric]
                if "model_turns" in draft:
                    details["retained_model_turns"] = draft["model_turns"]
            details["publication"] = checked_publication(publication)
            if first is None:
                first = task.name
                if handoff is not None:
                    peer_job, = (job for job in drafts if job is not finished)
                    peer, peer_attempt, draft_trace = drafts[peer_job]
                    early = (invalidation(task, peer) if invalidation is not None and not peer_job.done() else {})
                    deferred = {}
                    if defer_handoff or read_handoff:
                        with draft_events:
                            boundary = len(draft_trace)
                        validated, deferred = validate_live_draft(peer, peer_job, draft_trace, boundary)
                        if validated is not None or deferred.get("deferred_draft_incomplete"):
                            original = peer_job.result()
                            kept = (sum(q.get("status") == 200 and not q.get("draft_auxiliary")
                                        for q in original.get("provider_requests", ())) if validated else 0)
                            records[peer.name] = {"draft": original, "reused_model_turns": kept,
                                                  **({"publication": validated} if validated else {})}
                            online = {"ready_at": perf_counter(), **deferred}
                            break
                    head_trace = []
                    def run_handoff(launch, *, overlap=False, prestarted=None):
                        with ((nullcontext(prestarted) if prestarted else start_handoff(launch, peer, overlap)) as finish,
                              authority.begin(merge_policy="replay") as continuation):
                            mark(handoff_trace, "continuation_workspace_ready")

                            def replay_call(call):
                                reply = invoke(peer, continuation, "handoff", call)
                                if call.name != "done":
                                    head_trace.append((call, response_json(reply)))
                                return reply

                            outcome = finish(replay_call)
                            published = None
                            if outcome["completed"]:
                                with span(handoff_trace, "continuation_close_check"):
                                    check(continuation.draft)
                                with span(handoff_trace, "continuation_publication"):
                                    published = checked_publication(authority.finish(continuation))
                            return outcome, published

                    outcome, published = run_handoff(handoff, overlap=overlap_startup, prestarted=prepared_client)
                    if (handoff_fallback is not None and outcome.get("resume_unavailable")
                            and not outcome.get("provider_requests")):
                        # Dispose of the tested child before opening a fresh one.
                        # The failed cut may have issued a mutating tool call.
                        rejected = outcome
                        head_trace.clear()
                        outcome, published = run_handoff(handoff_fallback)
                        outcome = {**outcome, "native_fallback": rejected.get("resume_reason", "unsupported")}
                    ready_at = perf_counter()
                    old = peer_job.result()
                    replayed_tools, divergent_tool = 0, None
                    for (call, observation), (previous, expected) in zip(head_trace, draft_trace):
                        if call != previous:
                            divergent_tool = replayed_tools
                            break
                        replayed_tools += 1
                        if observation != expected:
                            divergent_tool = replayed_tools - 1
                            break
                    requests = outcome.get("provider_requests", ())
                    kept = sum(request.get("source") == "draft-reuse"
                               and not request.get("draft_match", {}).get("auxiliary") for request in requests)
                    kept += outcome.get("retained_model_turns", 0)
                    draft_replies = sum(request.get("status") == 200 and not request.get("draft_auxiliary")
                                        for request in old.get("provider_requests", ()))
                    fallback = None
                    if published is None and resume is not None and divergent_tool is not None:
                        resumed = continue_attempt(peer, old, draft_trace, divergent_tool)
                        if resumed is not None:
                            fallback, publication = resumed
                            if publication is not None:
                                published = checked_publication(publication)
                                kept = fallback.get("retained_model_turns", 0)
                            ready_at = perf_counter()
                    records[peer.name] = {"draft": old, "retry": {**outcome, "online_handoff": True},
                                          "reused_model_turns": kept,
                                          **({"fallback": fallback} if fallback is not None else {}),
                                          **({"publication": published} if published else {})}
                    online = {"ready_at": ready_at, "early_invalidation": early, **deferred,
                              "replayed_tool_calls": replayed_tools, "first_divergent_tool": divergent_tool,
                              "first_divergent_tool_name": (head_trace[divergent_tool][0].name
                                                            if divergent_tool is not None else None),
                              "handoff_peer_draft_replies": draft_replies,
                              "handoff_reuse_share": kept / draft_replies if draft_replies else None}
                    break
        startup.close()
        missing = []
        trail_by_task = {task.name: (job, trail) for job, (task, _, trail) in drafts.items()}
        for task in tasks:
            job, trail = trail_by_task[task.name]
            details = records.setdefault(task.name, {"draft": job.result(), "reused_model_turns": 0})
            if "publication" in details:
                continue
            original = details["draft"]
            reason = "continuation-incomplete" if original["completed"] else "draft-incomplete"
            recovery = details["recovery"] = {"reason": reason}
            if recover_native is not None and not original["completed"]:
                with authority.begin(merge_policy="replay") as retry:
                    recovered = recover_native(task, lambda call: invoke(task, retry, "recovery-native", call))
                    recovery["native"] = recovered
                    if recovered["completed"]:
                        check(retry.draft)
                        publication = authority.finish(retry)
                        if publication.status is Status.COMMITTED:
                            details["publication"] = checked_publication(publication)
            elif resume is not None and not original["completed"]:
                recovered = continue_attempt(task, original, trail, None, recovery=True)
                if recovered is not None:
                    recovery["native"], publication = recovered
                    if publication is not None and publication.status is Status.COMMITTED:
                        details["publication"] = checked_publication(publication)
            if "publication" in details:
                recovery["path"] = "native-resume"
                details["reused_model_turns"] = recovery["native"].get("retained_model_turns", 0)
            else:
                recovery["path"] = "fresh-session"
                with authority.begin(merge_policy="replay") as retry:
                    outcome = run_fresh(task, lambda call: invoke(task, retry, "recovery-fresh", call))
                    recovery["fresh"] = outcome
                    if outcome["completed"]:
                        check(retry.draft)
                        publication = authority.finish(retry)
                        if publication.status is Status.COMMITTED:
                            details["publication"] = checked_publication(publication)
            if "publication" not in details:
                missing.append(task.name)
            elif first is None:
                first = task.name
            online["ready_at"] = perf_counter()
    if missing:
        raise IncompletePublication({"fork_s": fork_s, "first_published": first, "actors": records,
                                     **online, "ready_at": None, "unpublished_tasks": missing})
    head = scope.enter_context(authority.read_head())
    return head, {"fork_s": fork_s, "first_published": first, "actors": records, **online}
