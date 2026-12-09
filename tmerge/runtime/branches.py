"""Draft concurrently and publish validated workspace changes."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import dataclass, replace
from queue import Empty, Queue
from threading import Event
from time import perf_counter
from tmerge.runtime import lifecycle as critical_path
from tmerge.runtime.inference_handoff import DraftCancelled, DraftInference
from tmerge.runtime.observation_recapture import ObservationSource, observation_settings
from tmerge.runtime.replay import response_json
from .write_evidence import unpack
from .footprints import Footprint, Publication, ToolJournal, disjoint, intersects
from .invalidation import PublicationInvalidation, read_scope, recorded_scope
from .model_calls import Attempt, Conflict, Grade, RunModels, access_call, attempt_details, charge
from .pool import PublicationForkPool, allocate_ready
from .publication_order import EXTRA_CALL_LIMIT, PublicationBranch, RaceAdmission, RaceBudget, dependent_model_time, first_valid, inflight_race_hint
from .replay_storage import select_storage

class AttemptAbandoned(RuntimeError):
    """A branch voluntarily stopped."""

@dataclass(frozen=True)
class ReadyDraft:
    actor: int
    finished: float
    redo: object = None
    observed: Footprint | None = None

def finish_order(ready):
    return min(ready, key=lambda draft: (draft.finished, draft.actor)).actor

def least_observed_invalidation(ready):
    """Break ready-set ties by the observed writer-to-reader fanout."""
    if any((draft.observed is None for draft in ready)):
        return finish_order(ready)
    return min(ready, key=lambda draft: (sum((intersects(draft.observed.writes, peer.observed.reads) for peer in ready if peer != draft)), draft.finished, draft.actor)).actor

def run_branches(workspace, root, tasks, model, provider, *, order=None, ordering=finish_order, warm=None, started_at=None, access_log=None, on_drafts_ready=None, allowed_first=None, recapture_on_mismatch=False):
    """Adopt ready private drafts, merging certified groups and replaying the rest.

    Ordering is a pure selector so the authority can inspect the next group member.
    """
    actors = tuple(range(len(tasks)))
    order = actors if order is None else tuple(order)
    if not actors or sorted(order) != list(actors):
        raise ValueError('Expected a permutation of participants')
    race_extra_calls = EXTRA_CALL_LIMIT
    if allowed_first is not None and (not allowed_first or not set(allowed_first) <= set(actors)):
        raise ValueError('Publication precedence must allow an existing participant')
    started = perf_counter() if started_at is None else started_at
    models = RunModels(provider, started, recapture_on_mismatch=recapture_on_mismatch)
    attempts, published, abandoned, failures, queue_delay, paths = ({}, [], [], [], {}, {})
    declined = {}
    draft_ready = Queue()
    publication_race = ordering is finish_order
    cost_aware_race = True
    race_inflight_admission = True
    invalidation = None
    race_budget = RaceBudget(race_extra_calls)
    race_history = []
    admission_history = []
    admission = None
    journal_turns = {}
    certify_footprint = getattr(workspace, 'tool_footprint', lambda call, response: None)
    settle_observation = getattr(workspace, 'settle_observation', None)
    annotations = getattr(workspace, 'practical_annotations', None) or {} if recapture_on_mismatch else {}

    def capture_settings(call):
        if settle_observation is None or not annotations or (not workspace.is_read(call)):
            return None
        return observation_settings(annotations.get(call.name, {}))

    def certify(call, response):
        proof = certify_footprint(call, response)
        if proof is not None and (not proof.writes) and (capture_settings(call) is not None):
            return replace(proof, deterministic=False)
        return proof
    checked = getattr(workspace, 'invoke_checked', workspace.invoke)
    evidence = getattr(workspace, 'access_evidence', None)

    def invalidation_scope(record):
        if record.footprint is None and evidence is not None:
            try:
                access = evidence(record.call, record.response)
            except (KeyError, ValueError, TypeError, IndexError, AttributeError):
                access = None
            if access is not None:
                return (access.reads, access.writes)
        return recorded_scope(record)

    def probe_scope(record):
        reads, writes = invalidation_scope(record)
        observed_reads = getattr(workspace, 'observed_read_keys', None)
        if observed_reads is not None:
            reads = frozenset(reads) | observed_reads(record.call, record.response)
        return (reads, writes)
    phases = dict.fromkeys(('fork_s', 'initial_fork_s', 'publication_replay_fork_s', 'publication_transfer_fork_s', 'publication_s', 'validate_s', 'merge_s', 'replay_s', 'checkpoint_s', 'rollback_s', 'verify_s', 'probe_s'), 0.0)
    group_sizes = []
    checkpoint_errors = {}
    storage_by_actor, replay_batches = ({}, [])
    checkpoints = 0
    restored = replayed_in_place = 0
    use_in_place = getattr(workspace, 'supports_in_place_replay', lambda: False)()
    read_only_tool = getattr(workspace, 'replay_read_only', lambda call: False)
    estimate_storage = getattr(workspace, 'estimate_replay_storage', lambda owner: None)
    peak = workspace.live_containers()

    def launch(owner, actor, phase, inference, journal=None, *, stop=None, before_tool=None, guard=None):
        label = f'{phase}:{actor}'
        record = Attempt()
        attempts[label] = record

        def invoke(call):
            if stop is not None and stop.is_set():
                raise DraftCancelled
            if before_tool is not None:
                before_tool(call)

            def execute(operation):
                return access_call(access_log, owner, actor, phase, operation, checked if journal is not None else workspace.invoke, shared=False)
            category = 'replayed_tools' if phase.startswith(('early-', 'replay', 'retry', 'staging-', 'order-race-')) else 'other'
            if guard is None:
                reply, effect = unpack(execute(call))
            else:
                executed = []

                def observe(operation):
                    executed.append(execute(operation))
                    return executed[-1]
                reply = guard.replay(call, observe, version_reads=not inference.missed)
                effect = unpack(executed[0])[1] if executed else None
            if journal is not None:
                footprint = certify(call, reply)
                if admission is not None and phase.startswith(('draft', 'early-')):
                    position = inference.request_count if phase == 'draft' else inference.turn
                    journal_turns.setdefault(label, []).append(position - 1)
                journal.append(call, reply, footprint, effect)
                if phase == 'draft' and invalidation.feed.version and (footprint is not None and footprint.reads or (footprint is None and evidence is not None)):
                    draft_ready.put(('read', actor, None))
            record.trace.append((call, response_json(reply)))
            return reply

        def tool(call):
            return invoke(call)
        tool.draft = owner
        if recapture_on_mismatch and getattr(inference, 'accepts_observation', False):

            def observation_source(call, receipt):
                settings = capture_settings(call)
                if settings is None or settings.retries == 0:
                    return None
                position = len(record.trace) - 1
                if position < 0 or record.trace[position] != (call, response_json(receipt)):
                    return None
                if journal is not None:
                    entry = journal.at(position)
                    if entry.effect is not None or (entry.footprint is not None and entry.footprint.writes):
                        return None

                def capture():
                    settle_observation(owner)
                    return workspace.invoke(owner, call, shared=False)

                def accept(value):
                    if journal is not None:
                        journal.update_observation(call, value)
                    record.trace[position] = (call, response_json(value))
                return ObservationSource(settings, capture, accept)
            tool.observation_source = observation_source
        try:
            record.value = workspace.run(tasks[actor], tool, inference, model)
            if not workspace.completed(record.value):
                record.error = 'incomplete-agent'
        except AttemptAbandoned as error:
            if not phase.startswith('order-race-'):
                abandoned.append(actor)
            record.error = str(error) or 'attempt-abandoned'
        except DraftCancelled:
            record.error = 'superseded'
        except Exception as error:
            record.error = f'{type(error).__name__}: {error}'
        finally:
            record.finished = perf_counter() - started
            record.record_failure_step(inference)
            if journal is not None:
                journal.close()
        return record

    def new_candidate(owner, scope, phase):
        nonlocal peak
        reservation = None
        if reservation is None:
            began = perf_counter()
            with charge(phases, 'fork_s'), charge(phases, phase):
                child = scope.enter_context(workspace.fork(owner))
            if admission is not None:
                admission.observe_fork(perf_counter() - began)
        else:
            reservation.event['used_for'] = phase
            child = reservation.take(scope, None.clock)
            if admission is not None:
                admission.observe_fork(reservation.event['refill_finished_s'] - reservation.event['refill_started_s'])
        peak = max(peak, workspace.live_containers())
        return child

    def transfer(owner, actor, incumbent, donor):
        publication = Publication(incumbent, donor, certify=certify, is_read=workspace.is_read, apply=lambda record, execute: workspace.apply_certified_write(owner, record, execute))
        return publication.transfer(lambda call: access_call(access_log, owner, actor, 'direct', call, checked), lambda: None, eager=False)

    def ordered(ready):
        actor = ordering(tuple(ready))
        item = next((item for item in ready if item.actor == actor), None)
        if item is None:
            raise ValueError('Publication order must select a ready draft')
        return item
    incumbent = ToolJournal(require_effects=True)
    grade = Grade(False)
    lost = None
    result_ready = None
    authority = ExitStack()
    with ExitStack() as batch:
        with charge(phases, 'fork_s'), charge(phases, 'initial_fork_s'):
            owners = batch.enter_context(warm.take() if warm is not None else allocate_ready(workspace, root, len(actors)))
        if cost_aware_race and publication_race:
            admission = RaceAdmission(getattr(warm, 'fill_s', phases['initial_fork_s']), len(owners))
        batch.callback(lambda: authority.close())
        peak = max(peak, workspace.live_containers())
        head = root
        stops = [Event() for actor in actors]
        ledgers = [DraftInference(models.connection(f'draft:{actor}', stop=stops[actor]), keep_payloads=recapture_on_mismatch) for actor in actors]
        journals = [ToolJournal(require_effects=True) for _ in actors]

        def draft(actor):
            stop = stops[actor]
            inference = ledgers[actor]
            try:
                outcome = launch(owners[actor], actor, 'draft', inference, journals[actor], stop=stop)
            finally:
                inference.close()
            observed = None
            if ordering is not finish_order and access_log is not None:
                footprint, unknown = access_log.draft_accesses(workspace, actor)
                if not unknown:
                    observed = footprint
            return ReadyDraft(actor, outcome.finished, observed=observed)

        def adopt(child, scope):
            nonlocal head, authority
            authority.close()
            authority = scope.pop_all()
            head = child

        def commit(actor, journal, path, selected=None, *, reconsider=True):
            if journal is not None:
                for record in journal.current_entries():
                    incumbent.append(record.call, record.response, record.footprint, record.effect)
            published.append(actor)
            paths[actor] = path
            if invalidation is not None:
                invalidation.commit(actor, head, journal, reconsider=reconsider)

        def guard_on_fork(actor, outcome, path):
            """Replay every native call and compare observations before adopting its effects."""
            actual = ToolJournal(require_effects=True)
            with ExitStack() as scope, charge(phases, 'validate_s'):
                try:
                    target = new_candidate(head, scope, 'publication_transfer_fork_s')
                    for call, expected in outcome.trace:
                        reply, effect = unpack(access_call(access_log, target, actor, path, call, checked))
                        if response_json(reply) != expected:
                            return False
                        actual.append(call, reply, certify(call, reply), effect)
                except (OSError, RuntimeError):
                    return False
                actual.close()
                adopt(target, scope)
                commit(actor, actual, path)
            return True

        def admit_redo(actor, redo):
            if invalidation.active.get(actor) is not redo:
                return False
            outcome = redo.job.result()
            if redo.stop.is_set() or outcome.error:
                invalidation.release(actor, redo)
                invalidation.consider(actor, head)
                return False
            if redo.version != invalidation.feed.version:
                invalidation.release(actor, redo)
                passed = guard_on_fork(actor, outcome, 'early-reguarded')
                if not passed:
                    invalidation.consider(actor, head)
                return passed
            adopt(redo.owner, redo.scope)
            invalidation.release(actor, redo)
            commit(actor, redo.journal, 'early-redo', (f'early-{redo.number}:{actor}', outcome.finished))
            return True

        def replay_connection(actor, phase, saved, *, rewindable=False):
            return models.connection(f'{phase}:{actor}', ledger=saved, rewindable=rewindable)

        def compatible_group(notice, ready):
            group = []
            footprint = Footprint()
            item = notice
            others = [draft for draft in ready if draft.redo is None and draft.actor != notice.actor]
            while True:
                actor = item.actor
                journal = journals[actor]
                scope = journal.sealed_footprint() if not attempts[f'draft:{actor}'].error else None
                versions = incumbent.versions.current(scope.reads | scope.writes) if scope is not None else None
                if versions is None or any((stamps for _, stamps in versions)) or (not disjoint(scope, footprint)):
                    return group
                group.append(item)
                footprint = Footprint(footprint.reads | scope.reads, footprint.writes | scope.writes)
                if not others:
                    return group
                item = ordered(others)
                others.remove(item)

        def publish_group(group):
            if not group:
                return False
            combined = ToolJournal(require_effects=True)
            for record in incumbent.current_entries():
                combined.append(record.call, record.response, record.footprint, record.effect)
            with ExitStack() as scope:
                try:
                    target = new_candidate(head, scope, 'publication_transfer_fork_s')
                    with charge(phases, 'merge_s'):
                        for item in group:
                            journal = journals[item.actor]
                            if not transfer(target, item.actor, combined, journal):
                                declined[item.actor] = 'Group transfer rejected a version or native receipt'
                                return False
                            for record in journal.current_entries():
                                combined.append(record.call, record.response, record.footprint, record.effect)
                except RuntimeError as error:
                    declined[group[0].actor] = f'{type(error).__name__}: {error}'
                    return False
                adopt(target, scope)
            group_sizes.append(len(group))
            for item in group:
                commit(item.actor, journals[item.actor], 'group' if len(group) > 1 else 'direct')
            return True

        def stage_replay(actor, phase, saved, *, rewindable=False, report_failure=True):
            actual = ToolJournal(require_effects=True)
            with ExitStack() as scope:
                candidate = new_candidate(head, scope, 'publication_replay_fork_s')
                with charge(phases, 'replay_s'):
                    replay = replay_connection(actor, phase, saved, rewindable=rewindable)
                    outcome = launch(candidate, actor, phase, replay, actual)
                if outcome.error is None:
                    adopt(candidate, scope)
                    commit(actor, actual, phase)
                elif report_failure and actor not in abandoned:
                    failures.append(outcome.error)
                return outcome

        def replay_on_head(items, mode, ready_at):
            nonlocal checkpoints, restored, replayed_in_place, peak
            batched = mode == 'batch'
            executed = []
            failed = snapshot_failed = False
            undo = None
            with ExitStack() as checkpoint:

                def protect():
                    nonlocal undo, peak, checkpoints, snapshot_failed
                    if undo is None:
                        try:
                            with charge(phases, 'checkpoint_s'):
                                backup = workspace.backup(head)
                                undo = checkpoint.enter_context(backup)
                        except (OSError, RuntimeError) as error:
                            snapshot_failed = True
                            checkpoint_errors[actor] = f'{type(error).__name__}: {error}'
                            raise
                        checkpoints += 1
                        peak = max(peak, workspace.live_containers())

                def before_tool(call):
                    if not read_only_tool(call):
                        protect()
                for notice, phase, saved in items:
                    actor = notice.actor
                    if actor not in queue_delay:
                        queue_delay[actor] = ready_at(notice)
                    actual = ToolJournal(require_effects=True)
                    if mode == 'checkpoint':
                        try:
                            protect()
                        except (OSError, RuntimeError):
                            break
                    with charge(phases, 'replay_s'):
                        replay = replay_connection(actor, phase, saved, rewindable=batched or mode == 'lazy')
                        outcome = launch(head, actor, phase, replay, actual, before_tool=before_tool)
                    if outcome.error is not None:
                        failed = True
                        if not batched and (not snapshot_failed) and (actor not in abandoned):
                            failures.append(outcome.error)
                        break
                    executed.append((actor, actual, phase))
                if (failed or snapshot_failed) and undo is not None:
                    with ExitStack() as scope, charge(phases, 'rollback_s'):
                        replacement = scope.enter_context(workspace.restore(undo))
                        if replacement is head or replacement is root:
                            raise RuntimeError('Rollback must restore an independent owner')
                        peak = max(peak, workspace.live_containers())
                        adopt(replacement, scope)
                    restored += 1
                if not failed and (not snapshot_failed):
                    for actor, actual, phase in executed:
                        commit(actor, actual, f'{phase}-in-place')
                    replayed_in_place += len(executed)
            fallback = snapshot_failed or (batched and failed)
            if batched:
                replay_batches.append({'actors': [notice.actor for notice, _, _ in items], 'fell_back': fallback})
            if fallback:
                for notice, phase, saved in items:
                    actor = notice.actor
                    if actor not in queue_delay:
                        queue_delay[actor] = ready_at(notice)
                    if actor not in abandoned:
                        storage_by_actor[actor] = 'staging-after-checkpoint'
                        stage_replay(actor, f'staging-{phase}', saved, rewindable=True)

        def queued_replays(ready):
            rest = [notice for notice in ready if notice.redo is None]
            while rest:
                notice = ordered(rest)
                journal = journals[notice.actor]
                if notice.actor in abandoned or attempts[f'draft:{notice.actor}'].error:
                    break
                scope = journal.sealed_footprint()
                if scope is not None and incumbent.versions.complete:
                    versions = incumbent.versions.current(scope.reads | scope.writes)
                    if not any((stamps for _, stamps in versions)):
                        break
                yield notice
                rest.remove(notice)

        def publish_ready(notice, ready):
            actor = notice.actor
            if notice.redo is not None:
                return admit_redo(actor, notice.redo)
            outcome = attempts[f'draft:{actor}']
            if actor in abandoned:
                return True
            journal = journals[actor]
            if outcome.error is None:
                if head is root:
                    with ExitStack() as scope:
                        adopt(owners[actor], scope)
                    commit(actor, journal, 'promotion', (f'draft:{actor}', outcome.finished))
                    return True
                with charge(phases, 'validate_s'):
                    group = compatible_group(notice, ready)
                admitted_at = perf_counter()
                if publish_group(group):
                    for other in group[1:]:
                        queue_delay[other.actor] = admitted_at - started - other.finished - ready_probe_s
                        ready.remove(other)
                    return True
                if invalidation.changed_since(read_scope(journal, invalidation_scope), 0) and guard_on_fork(actor, outcome, 'original-reguarded'):
                    return True
            if (redo := invalidation.active.get(actor)) is not None and admit_redo(actor, redo):
                return True
            if outcome.error is not None and outcome.error != 'superseded':
                prefix = ledgers[actor].answered_prefix()
                storage_by_actor[actor] = 'staging-after-draft-failure'
                retry = stage_replay(actor, 'retry', prefix, rewindable=True, report_failure=False)
                if actor not in abandoned and retry.repeats_failure(outcome):
                    stage_replay(actor, 'retry-scratch', None)
                elif retry.error is not None and actor not in abandoned:
                    failures.append(retry.error)
                return True
            phase = 'replay' if outcome.error is None else 'retry'
            saved = ledgers[actor] if phase == 'replay' else None
            head_fork = None
            can_checkpoint = use_in_place and head is not root and (head_fork is None) and (not invalidation.active)
            costs = estimate_storage(head) if can_checkpoint else None
            followers = list(queued_replays(ready)) if can_checkpoint and costs is not None else []
            mode = select_storage('auto', costs, len(followers) + 1, all((read_only_tool(call) for call, _ in outcome.trace))) if can_checkpoint else 'staging'
            storage_by_actor[actor] = mode
            if mode == 'staging':
                stage_replay(actor, phase, saved)
            else:
                items = [(notice, phase, saved)]
                if mode == 'batch':
                    for follower in followers:
                        items.append((follower, 'replay', ledgers[follower.actor]))
                        ready.remove(follower)
                        storage_by_actor[follower.actor] = mode
                        resolved.add(follower.actor)
                replay_on_head(items, mode, lambda item: perf_counter() - started - item.finished - ready_probe_s)
            return True

        def collect(ready, *, wait):
            try:
                kind, actor, payload = draft_ready.get(block=wait)
            except Empty:
                return False
            if kind == 'read':
                invalidation.consider(actor, head)
            elif kind == 'draft':
                if actor not in resolved:
                    ready.append(payload.result())
            elif invalidation.active.get(actor) is payload:
                outcome = payload.job.result()
                if actor in resolved or payload.stop.is_set() or outcome.error:
                    invalidation.release(actor, payload)
                    if actor not in resolved:
                        invalidation.consider(actor, head)
                else:
                    ready.append(ReadyDraft(actor, outcome.finished, payload))
            return True

        def private_base(notice):
            if notice.redo is None:
                if head is root:
                    return (owners[notice.actor], journals[notice.actor], f'draft:{notice.actor}')
            else:
                redo = notice.redo
                if redo.version == invalidation.feed.version and (not redo.stop.is_set()):
                    return (redo.owner, redo.journal, f'early-{redo.number}:{notice.actor}')
            return None

        def successful(notice):
            base = private_base(notice)
            return base is not None and notice.actor not in abandoned and (attempts[base[2]].error is None)

        def may_conflict(first, peer, rival=None):
            left = private_base(first)[1]
            right = private_base(rival)[1] if rival is not None else journals[peer]
            first_scope, peer_scope = (left.sealed_footprint(), right.sealed_footprint())
            return first_scope is None or peer_scope is None or (not disjoint(first_scope, peer_scope))

        def estimate_race(notice, peer, ready_peer, alternate_eligible):
            _, first_journal, first_lane = private_base(notice)
            _, peer_journal, peer_lane = private_base(ready_peer) if ready_peer is not None else (None, journals[peer], f'draft:{peer}')
            with models.lock:
                durations = {lane: [(q['turn'], q.get('recorded_latency_s') or q['end_s'] - q['start_s']) for q in models.requests if q['role'] == lane and 'end_s' in q and (not q.get('error'))] for lane in (first_lane, peer_lane)}
                pending_sample = tuple(([dict(q) for q in models.requests if q['role'] == lane] for lane in (first_lane, peer_lane))) if race_inflight_admission and alternate_eligible and (ready_peer is None) else None
            first_tail = dependent_model_time(first_journal, peer_journal, journal_turns.get(peer_lane, ()), durations[peer_lane], invalidation_scope)
            alternate_tail = dependent_model_time(peer_journal, first_journal, journal_turns.get(first_lane, ()), durations[first_lane], invalidation_scope)
            decision = admission.estimate(first_tail, alternate_tail, alternate_eligible=alternate_eligible)
            probe_keys = frozenset()
            if pending_sample is not None and (not decision['admitted']) and (first_tail == alternate_tail == 0):
                hint = inflight_race_hint(first_journal, peer_journal, journal_turns.get(first_lane, ()), journal_turns.get(peer_lane, ()), *pending_sample, probe_scope, perf_counter() - started, decision['estimated_fork_cost_s'])
                if hint is not None:
                    probe_keys, pending_s, replay_s = hint
                    decision.update(admitted=True, inflight_probe=True, inflight_elapsed_s=pending_s, alternate_one_decision_s=replay_s, estimated_savings_s=pending_s - replay_s)
            admission_history.append({'first': notice.actor, 'peer': peer, **decision})
            return (decision['admitted'], probe_keys)

        def run_promoted(base, actor, phase, inference, actual, stop):
            """Use the sealed workspace as the private head for this order."""
            nonlocal checkpoints
            selected, sealed, _ = base
            combined = ToolJournal(require_effects=True)
            for record in (*incumbent.current_entries(), *sealed.current_entries()):
                combined.append(record.call, record.response, record.footprint, record.effect)
            guard = Publication(combined, journals[actor], certify=certify, is_read=workspace.is_read, apply=None, validate_read=lambda record: workspace.check_read_version(selected, record) if hasattr(workspace, 'check_read_version') else False)
            return launch(selected, actor, phase, inference, actual, stop=stop, guard=guard)
            with ExitStack() as scope:
                try:
                    with charge(phases, 'checkpoint_s'):
                        scope.enter_context(workspace.backup(selected))
                except (OSError, RuntimeError) as error:
                    checkpoint_errors[actor] = f'{type(error).__name__}: {error}'
                    return Attempt(error=str(error), finished=perf_counter() - started)
                checkpoints += 1
                return launch(selected, actor, phase, inference, actual, stop=stop, guard=guard)

        def recover_promoted(first):
            if first.redo is not None:
                invalidation.release(first.actor, first.redo)
            stage_replay(first.actor, 'replay', ledgers[first.actor], rewindable=True)
            return True

        def continue_on_promoted(first, peer):
            """Extend the private head while retaining its predecessor for recovery."""
            nonlocal replayed_in_place
            actor = first.actor
            base = private_base(first)
            selected, sealed, first_lane = base
            phase = 'replay-promoted'
            actual = ToolJournal(require_effects=True)
            stop = Event()
            inference = models.connection(f'{phase}:{peer}', ledger=ledgers[peer], speculative=True, stop=stop, wait_source=f'draft:{peer}')
            began = perf_counter()
            with charge(phases, 'replay_s'):
                outcome = critical_path.on_lane(None, f'{phase}:{peer}', run_promoted, base, peer, phase, inference, actual, stop)
            if outcome.error is not None:
                return recover_promoted(first)
            with ExitStack() as scope:
                adopt(selected, first.redo.scope if first.redo is not None else scope)
            invalidation.published.update((actor, peer))
            commit(actor, sealed, 'promotion', reconsider=False)
            commit(peer, actual, 'replay-promoted-in-place')
            replayed_in_place += 1
            storage_by_actor[peer] = 'promoted'
            return True

        def race_pair(notice, eligible):
            nonlocal replayed_in_place
            if not (publication_race and (race_budget.remaining or admission is not None) and successful(notice)):
                return False
            precedes = head is root and allowed_first is not None and (len(allowed_first) < 2)
            if precedes and admission is None:
                return False
            allow_reverse = bool(race_budget.remaining) and (not precedes)
            ready_peer = next((other for other in eligible if successful(other) and may_conflict(notice, other.actor, other)), None)
            if ready_peer is None and len(actors) == 2 and (head is root):
                peer = 1 - notice.actor
                conflicting = may_conflict(notice, peer)
                if not conflicting and admission is None:
                    return False
                peer_draft = draft_jobs[peer]
            elif ready_peer is not None:
                peer = ready_peer.actor
                peer_draft = ready_peer.redo.job if ready_peer.redo is not None else draft_jobs[peer]
                conflicting = True
            else:
                return False
            if peer_draft is draft_jobs[peer] and peer_draft.done():
                if attempts[f'draft:{peer}'].error not in (None, 'superseded'):
                    return False
            peer_started = True
            if peer in abandoned:
                return False
            probe_keys = frozenset()
            if admission is not None:
                admitted, probe_keys = estimate_race(notice, peer, ready_peer, allow_reverse and peer_started and conflicting)
                if not admitted:
                    return continue_on_promoted(notice, peer)
            elif not peer_started:
                return False
            branches = []
            index = len(race_history) + 1
            promote_primary = admission is not None and True

            def branch(first, actor, side):
                base = private_base(first)
                if base is None:
                    return None
                promoted = promote_primary and side == 'primary'
                deferred_fork = admission is not None and side == 'alternate'
                scope = first.redo.scope if promoted and first.redo is not None else batch.enter_context(ExitStack())
                phase = f'order-race-{index}-{side}'
                role = f'{phase}:{actor}'
                owner = base[0] if promoted else None
                reservation = None
                if not (promoted or deferred_fork):
                    try:
                        owner = new_candidate(base[0], scope, 'publication_replay_fork_s')
                    except (OSError, RuntimeError):
                        scope.close()
                        return None
                journal, stop = (ToolJournal(require_effects=True), Event())
                shutdown.callback(stop.set)
                probe_budget = RaceBudget(1) if probe_keys and side == 'alternate' else None

                def reserve_alternate():
                    if probe_budget is not None:
                        probe_budget.reserve()
                    race_budget.reserve()
                inference = models.connection(role, ledger=ledgers[actor], speculative=True, stop=stop, wait_source=f'draft:{actor}', before_fresh=reserve_alternate if side == 'alternate' else None)
                candidate = PublicationBranch(first, actor, owner, scope, journal, stop, role, None, perf_counter() - started)

                def continue_branch():
                    nonlocal peak
                    if promoted:
                        return run_promoted(base, actor, phase, inference, journal, stop)
                    if reservation is not None:
                        try:
                            candidate.owner = reservation.take(scope, None.clock)
                            if admission is not None:
                                admission.observe_fork(reservation.event['refill_finished_s'] - reservation.event['refill_started_s'])
                            peak = max(peak, workspace.live_containers())
                        except (OSError, RuntimeError) as error:
                            return Attempt(error=str(error), finished=perf_counter() - started)
                    elif deferred_fork and (not stop.is_set()):
                        try:
                            candidate.owner = new_candidate(base[0], scope, 'publication_replay_fork_s')
                        except (OSError, RuntimeError) as error:
                            return Attempt(error=str(error), finished=perf_counter() - started)
                    if stop.is_set():
                        return Attempt(error='superseded', finished=perf_counter() - started)
                    return launch(candidate.owner, actor, phase, inference, journal, stop=stop)
                candidate.job = pool.submit(critical_path.on_lane, None, role, continue_branch)
                branches.append(candidate)
                return candidate
            primary = branch(notice, peer, 'primary')
            if primary is None:
                return False

            def alternate(draft):
                other = ready_peer or draft
                if successful(other) and may_conflict(notice, peer, other):
                    if probe_keys:
                        writes = frozenset((key for record in private_base(other)[1].current_entries() for key in invalidation_scope(record)[1]))
                        if not probe_keys.intersection(writes):
                            return None
                    return branch(other, notice.actor, 'alternate')
                return None
            winning_role = None
            try:
                winner = first_valid(primary, peer_draft, alternate)
                winning_role = winner.role if winner is not None else None
            finally:
                for candidate in branches:
                    if candidate.role != winning_role:
                        candidate.stop.set()
            race_history.append({'first_choices': [notice.actor, peer], 'lanes': [b.role for b in branches], 'winner': winning_role})
            if winner is None:
                return recover_promoted(notice) if promote_primary else False
            first = winner.first
            _, first_journal, first_lane = private_base(first)
            adopt(winner.owner, winner.scope)
            if invalidation is not None:
                invalidation.published.update((first.actor, winner.actor))
            commit(first.actor, first_journal, 'order-race-first', reconsider=False)
            commit(winner.actor, winner.journal, 'order-race')
            if promote_primary and winner is primary:
                replayed_in_place += 1
                storage_by_actor[winner.actor] = 'promoted'
            stops[first.actor].set()
            stops[winner.actor].set()
            return True
        resolved = set()
        with ThreadPoolExecutor(max_workers=len(actors) * 2) as pool, ExitStack() as shutdown:

            def launch_redo(redo, actor, number):
                phase = f'early-{number}'
                inference = models.connection(f'{phase}:{actor}', ledger=ledgers[actor], speculative=True, stop=redo.stop, wait_source=f'draft:{actor}')
                return pool.submit(critical_path.on_lane, None, f'{phase}:{actor}', launch, redo.owner, actor, phase, inference, redo.journal, stop=redo.stop)
            invalidation = PublicationInvalidation(journals, lambda owner, scope: new_candidate(owner, scope, 'early_fork_s'), launch_redo, draft_ready.put, lambda: perf_counter() - started, stops, scope=invalidation_scope)
            shutdown.callback(invalidation.stop)
            batch.callback(invalidation.close)
            draft_jobs = {}
            for actor in order:
                job = pool.submit(critical_path.on_lane, None, f'draft:{actor}', draft, actor)
                draft_jobs[actor] = job
                job.add_done_callback(lambda job, actor=actor: draft_ready.put(('draft', actor, job)))
            ready = []
            ready_probe_s = 0.0
            if on_drafts_ready is not None:
                while len(ready) != len(actors):
                    collect(ready, wait=True)
                before = phases['probe_s']
                with charge(phases, 'probe_s'):
                    on_drafts_ready(owners)
                ready_probe_s = phases['probe_s'] - before
            while len(resolved) < len(actors):
                while collect(ready, wait=False):
                    pass
                eligible = list(ready)
                if head is root and allowed_first is not None and set(allowed_first) - resolved:
                    eligible = [item for item in eligible if item.actor in allowed_first]
                if not eligible:
                    collect(ready, wait=True)
                    continue
                notice = ordered(eligible)
                ready.remove(notice)
                eligible.remove(notice)
                queue_delay[notice.actor] = perf_counter() - started - notice.finished - ready_probe_s
                with charge(phases, 'publication_s'):
                    if race_pair(notice, eligible) or publish_ready(notice, eligible):
                        resolved.add(notice.actor)
                        resolved.update(published)
                ready = [item for item in ready if item.actor not in resolved]
            if head is not root:
                result_ready = perf_counter() - started - phases['probe_s']
        if result_ready is not None:
            phases['early_drain_s'] = perf_counter() - started - phases['probe_s'] - result_ready
        if head is not root:
            if result_ready is None:
                result_ready = perf_counter() - started - phases['probe_s']
            with charge(phases, 'verify_s'):
                grade = workspace.grade(head, tasks, attempts)
                lost = workspace.lost_updates(root, head, tasks, grade, attempts)
        disposal_started = perf_counter()
    ended = perf_counter()
    summary = models.summary()
    return {
        "success": grade.joint, "branches": grade.per_task,
        "publication_order": published, "publication_paths": paths,
        "publication_declines": declined, "group_sizes": group_sizes,
        "in_place_publications": replayed_in_place, "restores": restored,
        "checkpoint_count": checkpoints, "checkpoint_errors": checkpoint_errors,
        "replay_batches": replay_batches, "attempts": attempt_details(attempts),
        "failures": failures, "early_redo_starts": invalidation.starts,
        "early_redo_cancellations": invalidation.cancellations,
        "publication_alternates": race_history,
        "alternate_model_calls": race_extra_calls - race_budget.remaining,
        **summary,
    }
