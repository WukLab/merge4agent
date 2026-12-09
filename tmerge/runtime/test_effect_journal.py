"""Exercise the durable publication point and interrupted delivery fencing."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from tmerge.gateway import AuthorityBlocked

from .effect_journal import EffectIntent, EffectJournal, JournalHead, PublicationChanged


class EffectJournalTest(unittest.TestCase):
    def setUp(self):
        folder = self.enterContext(TemporaryDirectory())
        self.path = Path(folder) / "authority.sqlite"
        self.journal = EffectJournal(self.path)
        self.origin = self.journal.initialize("app", "original")

    def test_committed_head_and_ordered_intents_survive_reopen_without_duplicates(self):
        intents = (EffectIntent("outbox", {"notification": "first"}),
                   EffectIntent("outbox", {"notification": "second"}))
        committed = self.journal.publish("app", "publish-a", self.origin, "next", intents)
        reopened = EffectJournal(self.path)
        self.assertEqual(reopened.initialize("app", "discarded"), committed)
        self.assertEqual(reopened.publish("app", "publish-a", self.origin, "next", intents), committed)
        self.assertEqual(len(reopened.receipts("app", "publish-a")), 2)
        with self.assertRaises(PublicationChanged):
            reopened.publish("app", "publish-a", self.origin, "next", intents[:1])
        first = reopened.claim_next("app")
        self.assertEqual(first.payload, {"notification": "first"})
        self.assertIsNone(reopened.claim_next("app"))
        reopened.settle(first, known=True, receipt={"accepted": True})
        second = reopened.claim_next("app")
        self.assertEqual(second.payload, {"notification": "second"})
        self.assertNotEqual(second.key, first.key)

    def test_two_publications_can_never_enqueue_for_the_same_head(self):
        def publish(key):
            try:
                return self.journal.publish("app", key, self.origin, key, (EffectIntent("outbox", {"key": key}),))
            except PublicationChanged:
                return None

        with ThreadPoolExecutor(max_workers=2) as pool:
            heads = [result for result in pool.map(publish, ("a", "b")) if result is not None]
        self.assertEqual(len(heads), 1)
        winner, = heads
        self.assertEqual(self.journal.head("app"), winner)
        self.assertEqual(self.journal.claim_next("app").payload, {"key": winner.checkpoint})

    def test_barrier_fences_publication_and_interrupted_delivery_requires_reconciliation(self):
        head = self.journal.publish("app", "barrier", self.origin, "prefix", (
            EffectIntent("outbox", {"notify": 1}), EffectIntent("barrier", {"create": "item"}),
        ))
        with self.assertRaisesRegex(AuthorityBlocked, "pending"):
            self.journal.publish("app", "too-early", head, "later")
        first = self.journal.claim_next("app")
        self.journal.settle(first, known=True)
        barrier = self.journal.claim_next("app")
        self.assertEqual(barrier.mode, "barrier")
        reopened = EffectJournal(self.path)
        self.assertEqual(reopened.recover_interrupted("app"), 1)
        with self.assertRaisesRegex(AuthorityBlocked, "reconciliation"):
            reopened.claim_next("app")
        with self.assertRaisesRegex(AuthorityBlocked, "indeterminate"):
            reopened.publish("app", "while-uncertain", head, "later")
        with self.assertRaises(AuthorityBlocked):
            reopened.settle(barrier, known=True)
        reopened.reconcile("app", barrier.key, delivered=True, receipt={"id": 42})
        self.assertEqual(reopened.receipts("app", "barrier")[-1]["receipt"], {"id": 42})
        self.assertIsNone(reopened.claim_next("app"))
        self.assertEqual(reopened.publish("app", "done", head, "later"), JournalHead(2, "later"))
