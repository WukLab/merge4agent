"""Offline tests of exact observation recapture across the request boundary."""

from collections import deque
import json
from time import perf_counter
from unittest import TestCase

from tmerge.runtime.inference_handoff import DraftInference
from tmerge.runtime.observation_recapture import Observation, ObservationSource, observation_settings, recapture
from tmerge.runtime.observations import ObservationUnsettled
from tmerge.runtime.replay import response_json

from tmerge.runtime.model_calls import RunModels


READ_ONLY = {"observationKind": "screenshot", "readOnlyHint": True,
             "sideEffectFree": True, "reinvocable": True}


def payload(frame, goal="Instruction"):
    return response_json({"model": "offline", "messages": [
        {"role": "system", "content": goal}, {"role": "user", "content": frame},
    ]})


class Provider:
    def __init__(self):
        self.calls = []

    def request(self, request):
        self.calls.append(request)
        return "fresh", 1


class ObservationRecaptureTests(TestCase):
    def setUp(self):
        self.port = Provider()
        self.draft = DraftInference(self.port, keep_payloads=True)
        self.expected = payload("recorded frame")
        self.first = payload("first capture")
        self.draft.request(self.expected, fetch=lambda _: ("recorded reply", 1))
        self.models = RunModels(self.port, perf_counter(), recapture_on_mismatch=True)
        self.connection = self.models.connection("replay:0", ledger=self.draft)
        self.accepted = []
        self.capture_calls = 0

    def observation(self, frames, **metadata):
        frames = deque(frames)

        def capture():
            self.capture_calls += 1
            frame = frames.popleft()
            if isinstance(frame, Exception):
                raise frame
            return frame

        source = ObservationSource(observation_settings({**READ_ONLY, **metadata}), capture, lambda _: None)
        return Observation(source, ("messages", 1, "content"), payload, self.accepted.append)


    def test_exhaustion_uses_first_capture_even_if_the_view_keeps_changing(self):
        self.assertEqual(self.connection.request(self.first, observation=self.observation(
            ["different", "a third view", "recorded frame"])), ("fresh", 1))
        self.assertEqual(self.capture_calls, 2)
        self.assertEqual(self.port.calls, [self.first])
        self.assertEqual(self.accepted, [])
        receipt, = self.models.summary()["observation_recaptures"]
        self.assertEqual(receipt["capture_count"], 3)
        self.assertFalse(receipt["hit"])

    def test_a_tape_reuse_veto_keeps_the_first_observation(self):
        self.port.reuse_turn = lambda *args: False
        self.connection.request(self.first, observation=self.observation(["recorded frame"]))
        self.assertEqual(self.port.calls, [self.first])
        self.assertEqual(self.accepted, [])
        self.assertFalse(self.models.summary()["observation_recaptures"][0]["hit"])

    def test_other_request_changes_are_never_recaptured(self):
        different = payload("first capture", goal="Different instruction")
        self.connection.request(different, observation=self.observation(["recorded frame"]))
        self.assertEqual(self.capture_calls, 0)
        self.assertEqual(self.port.calls, [different])
        self.assertEqual(self.models.summary()["observation_recaptures"], [])

    def test_write_or_incomplete_certification_cannot_register(self):
        for metadata in ({**READ_ONLY, "readOnlyHint": False},
                         {**READ_ONLY, "sideEffectFree": False},
                         {**READ_ONLY, "reinvocable": False}, {"readOnlyHint": True},
                         {**READ_ONLY, "observationKind": "spreadsheet"}):
            with self.subTest(metadata=metadata):
                self.assertIsNone(observation_settings(metadata))

    def test_zero_budgets_skip_recapture_and_inference_still_uses_the_first_value(self):
        for metadata in ({"observationKind": "a11y"}, {"observationRetries": 0}):
            with self.subTest(metadata=metadata):
                connection = self.models.connection("replay:0", ledger=self.draft, speculative=False, rewindable=True)
                observation = self.observation([], **metadata)
                self.assertIsNone(recapture(self.first, self.expected, observation))
                self.assertEqual(connection.request(self.first, observation=observation), ("fresh", 1))
        self.assertEqual(self.capture_calls, 0)
        self.assertEqual(self.port.calls, [self.first, self.first])
        self.assertEqual(self.models.summary()["observation_recaptures"], [])

    def test_certified_observation_metadata_rejects_invalid_budgets(self):
        for value in (-1, True, 1.5, "2", None):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "non-negative integer"):
                observation_settings({**READ_ONLY, "observationRetries": value})

    def test_two_identical_misses_can_precede_a_hit(self):
        exact = recapture(self.first, self.expected, self.observation(
            ["first capture", "recorded frame"]))
        self.assertEqual(exact.payload, self.expected)
        self.assertEqual(exact.count, 3)

    def test_unsettled_frame_never_becomes_a_request(self):
        self.connection.request(self.first, observation=self.observation(
            [ObservationUnsettled(), "recorded frame"]))
        self.assertEqual(self.port.calls, [])
        self.assertEqual(self.accepted, ["recorded frame"])

    def test_existing_runs_inherit_no_probes_and_no_new_fields(self):
        models = RunModels(self.port, perf_counter())
        models.connection("replay:0", ledger=self.draft).request(
            self.first, observation=self.observation(["recorded frame"]))
        self.assertEqual(self.capture_calls, 0)
        self.assertEqual(self.port.calls, [self.first])
        self.assertNotIn("observation_recaptures", models.summary())
