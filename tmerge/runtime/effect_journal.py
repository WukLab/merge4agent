"""Persist an authority head and its external effect intents in one transaction."""

from contextlib import closing, contextmanager
from dataclasses import dataclass
from hashlib import sha256
import json
import sqlite3
from uuid import uuid4

from tmerge.gateway import AuthorityBlocked

from .lifecycle import span, timed


class EffectNotSent(OSError):
    """Delivery failed before submitting the operation to its receiver."""


SCHEMA = """
CREATE TABLE IF NOT EXISTS heads (
    authority TEXT PRIMARY KEY,
    generation INTEGER NOT NULL,
    checkpoint TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS publications (
    authority TEXT NOT NULL REFERENCES heads(authority),
    publication TEXT NOT NULL,
    generation INTEGER NOT NULL,
    base_checkpoint TEXT NOT NULL,
    checkpoint TEXT NOT NULL,
    intent_digest TEXT NOT NULL,
    PRIMARY KEY (authority, publication),
    UNIQUE (authority, generation)
);
CREATE TABLE IF NOT EXISTS effects (
    effect_key TEXT PRIMARY KEY,
    authority TEXT NOT NULL,
    publication TEXT NOT NULL,
    generation INTEGER NOT NULL,
    ordinal INTEGER NOT NULL,
    mode TEXT NOT NULL CHECK (mode IN ('outbox', 'barrier')),
    payload TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending', 'sending', 'delivered', 'indeterminate', 'canceled')),
    claim TEXT,
    receipt TEXT,
    FOREIGN KEY (authority, publication) REFERENCES publications(authority, publication),
    UNIQUE (authority, generation, ordinal)
);
"""


@dataclass(frozen=True)
class JournalHead:
    generation: int
    checkpoint: str


@dataclass(frozen=True)
class EffectIntent:
    mode: str
    payload: dict


@dataclass(frozen=True)
class EffectDelivery:
    key: str
    mode: str
    payload: dict
    claim: str


class PublicationChanged(RuntimeError):
    """The journal already has a different committed head."""


def _encode(value):
    return json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":"))


def _digest(value):
    return sha256(_encode(value).encode()).hexdigest()


class _TimedCommit:
    def __init__(self, db):
        self.db = db

    def __enter__(self):
        return self.db.__enter__()

    def __exit__(self, *exc):
        with span("journal_commit", "sqlite_commit_or_rollback"):
            return self.db.__exit__(*exc)


class EffectJournal:
    """An external broker claims effects in publication and call order.

    A committed checkpoint identifier must be recoverable across authority
    restarts. The caller keeps the checkpoint until it is retired by the
    durable head pointer. Claim recovery requires an exclusive broker lease.
    """

    def __init__(self, path):
        self.path = path
        with closing(self._connect()) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(SCHEMA)

    def _connect(self):
        db = sqlite3.connect(self.path, timeout=10)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA synchronous=FULL")
        return db

    @contextmanager
    def _transaction(self):
        with span("journal", "transaction"), closing(self._connect()) as db, _TimedCommit(db):
            db.execute("BEGIN IMMEDIATE")
            yield db

    @staticmethod
    def _head(db, authority):
        row = db.execute("SELECT generation, checkpoint FROM heads WHERE authority = ?", (authority,)).fetchone()
        if row is None:
            raise KeyError(f"Unknown authority {authority!r}")
        return JournalHead(*row)

    def initialize(self, authority, checkpoint):
        with self._transaction() as db:
            db.execute("INSERT OR IGNORE INTO heads VALUES (?, 0, ?)", (authority, checkpoint))
            return self._head(db, authority)

    def head(self, authority):
        with closing(self._connect()) as db:
            return self._head(db, authority)

    @staticmethod
    def _check_publication_fence(db, authority):
        blocked = db.execute(
            """SELECT effect_key, state FROM effects WHERE authority = ?
                 AND (state IN ('sending', 'indeterminate') OR (mode = 'barrier' AND state = 'pending'))
               ORDER BY generation, ordinal LIMIT 1""", (authority,),
        ).fetchone()
        if blocked is not None:
            raise AuthorityBlocked(f"Effect {blocked['effect_key']} is {blocked['state']}")

    def check_publication(self, authority):
        """Check the fence before staging resources. Publish still checks atomically."""
        with closing(self._connect()) as db:
            self._check_publication_fence(db, authority)

    def publication_generation(self, authority, publication):
        with closing(self._connect()) as db:
            row = db.execute("SELECT generation FROM publications WHERE authority = ? AND publication = ?",
                             (authority, publication)).fetchone()
            return None if row is None else row["generation"]

    def confirm_publication(self, authority, publication, base, checkpoint, intents):
        """Resolve a commit error from the durable head and exact publication row."""
        with closing(self._connect()) as db:
            row = db.execute(
                """SELECT h.generation AS current_generation, h.checkpoint AS current_checkpoint,
                          p.generation, p.base_checkpoint, p.checkpoint, p.intent_digest
                   FROM heads h LEFT JOIN publications p ON h.authority = p.authority AND p.publication = ?
                   WHERE h.authority = ?""", (publication, authority),
            ).fetchone()
            if row is not None:
                head = JournalHead(row["current_generation"], row["current_checkpoint"])
                if head == base and row["generation"] is None:
                    return False
                digest = _digest(tuple((intent.mode, intent.payload) for intent in intents))
                recorded = (row["generation"], row["base_checkpoint"], row["checkpoint"], row["intent_digest"])
                if (head == JournalHead(base.generation + 1, checkpoint)
                        and recorded == (head.generation, base.checkpoint, checkpoint, digest)):
                    self._sync_confirmed_commit(db)
                    return True
        raise PublicationChanged("The journal no longer matches either side of this publication")

    @staticmethod
    def _sync_confirmed_commit(db):
        # A commit can be visible to another reader after a failed WAL sync.
        # Establish durability before returning success or delivering its effects.
        busy, pages, synced = db.execute("PRAGMA wal_checkpoint(FULL)").fetchone()
        if busy or pages < 0 or pages != synced:
            raise sqlite3.OperationalError("Could not sync the confirmed publication")

    def publish(self, authority, publication, base, checkpoint, intents=()):
        """Atomically compare the head, publish a new checkpoint and enqueue intents."""
        encoded = tuple((intent.mode, intent.payload) for intent in intents)
        modes = [mode for mode, _ in encoded]
        if any(mode not in ("outbox", "barrier") for mode in modes):
            raise ValueError("Unknown external effect mode")
        if "barrier" in modes[:-1]:
            raise ValueError("A response barrier must be the final effect of its publication")
        digest = _digest(encoded)
        new = JournalHead(base.generation + 1, checkpoint)
        with self._transaction() as db:
            previous = db.execute(
                """SELECT generation, base_checkpoint, checkpoint, intent_digest FROM publications
                   WHERE authority = ? AND publication = ?""", (authority, publication),
            ).fetchone()
            if previous is not None:
                if tuple(previous) != (new.generation, base.checkpoint, checkpoint, digest):
                    raise PublicationChanged("A repeated publication ID must identify the same checkpoint and effects")
                return new
            self._check_publication_fence(db, authority)
            if self._head(db, authority) != base:
                raise PublicationChanged("The authority head changed before publication")
            db.execute("INSERT INTO publications VALUES (?, ?, ?, ?, ?, ?)",
                       (authority, publication, new.generation, base.checkpoint, checkpoint, digest))
            db.execute("UPDATE heads SET generation = ?, checkpoint = ? WHERE authority = ?",
                       (new.generation, checkpoint, authority))
            db.executemany(
                """INSERT INTO effects (authority, publication, generation, ordinal, effect_key, mode, payload, state)
                   VALUES (?, ?, ?, ?, ?, ?, ?, 'pending')""",
                ((authority, publication, new.generation, ordinal, _digest([authority, publication, ordinal]),
                  mode, _encode(payload)) for ordinal, (mode, payload) in enumerate(encoded)),
            )
        return new

    def claim_next(self, authority, *, through_generation=None):
        with self._transaction() as db:
            row = db.execute(
                """SELECT effect_key, mode, payload, state FROM effects WHERE authority = ?
                     AND state IN ('pending', 'sending', 'indeterminate')
                     AND (? IS NULL OR generation <= ?)
                   ORDER BY generation, ordinal LIMIT 1""", (authority, through_generation, through_generation),
            ).fetchone()
            if row is None or row["state"] == "sending":
                return None
            if row["state"] == "indeterminate":
                raise AuthorityBlocked(f"Effect {row['effect_key']} requires reconciliation")
            claim = uuid4().hex
            db.execute("UPDATE effects SET state = 'sending', claim = ? WHERE effect_key = ?",
                       (claim, row["effect_key"]))
            return EffectDelivery(row["effect_key"], row["mode"], json.loads(row["payload"]), claim)

    def settle(self, delivery, *, known, receipt=None):
        self._settle_claim(delivery, "delivered" if known else "indeterminate", receipt)

    def return_pending(self, delivery):
        self._settle_claim(delivery, "pending", None)

    def _settle_claim(self, delivery, state, receipt):
        with self._transaction() as db:
            settled = db.execute(
                """UPDATE effects SET state = ?, receipt = ?, claim = NULL
                   WHERE effect_key = ? AND state = 'sending' AND claim = ?""",
                (state, _encode(receipt), delivery.key, delivery.claim),
            )
            if settled.rowcount != 1:
                raise AuthorityBlocked("The effect delivery claim is no longer current")

    def recover_interrupted(self, authority):
        """Fence interrupted sends after acquiring the exclusive broker lease."""
        with self._transaction() as db:
            result = db.execute(
                """UPDATE effects SET state = 'indeterminate', claim = NULL
                   WHERE authority = ? AND state = 'sending'""", (authority,),
            )
            return result.rowcount

    def reconcile(self, authority, key, *, delivered, receipt):
        """Record an operator's confirmed delivery or confirmed cancellation."""
        state = "delivered" if delivered else "canceled"
        with self._transaction() as db:
            result = db.execute(
                """UPDATE effects SET state = ?, receipt = ?
                   WHERE authority = ? AND effect_key = ? AND state = 'indeterminate'""",
                (state, _encode(receipt), authority, key),
            )
            if result.rowcount != 1:
                raise ValueError("Only an indeterminate effect can be reconciled")

    @timed("journal")
    def receipts(self, authority, publication):
        with closing(self._connect()) as db:
            rows = db.execute(
                """SELECT effect_key, mode, state, receipt FROM effects
                   WHERE authority = ? AND publication = ? ORDER BY ordinal""", (authority, publication),
            )
            receipts = []
            for row in rows:
                state = row["state"]
                receipt = json.loads(row["receipt"]) if row["receipt"] is not None else None
                # The stored terminal state means a known reply, including in
                # older journals. Expose whether the SMTP relay accepted it.
                if state == "delivered" and isinstance(receipt, dict) and receipt.get("transport") == "smtp":
                    status = receipt.get("status")
                    if receipt.get("accepted") is False and type(status) is int and 400 <= status < 600:
                        state = "deferred" if status < 500 else "refused"
                receipts.append({"key": row["effect_key"], "mode": row["mode"], "state": state, "receipt": receipt})
            return receipts
