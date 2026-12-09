"""Keep journaled application heads recoverable in the TClone checkpoint store."""

from contextlib import closing, contextmanager
import fcntl
from hashlib import sha256
import json
from pathlib import Path
import sys

from tmerge.gateway import AuthorityBlocked

from .backends import Checkpoint
from .effect_broker import EffectAuthority, EffectBroker, Endpoint
from .effect_journal import EffectJournal
from .lifecycle import span
from .replay import response_json
from .smtp_outbox import MailEndpoint
from .socket_inventory import audit_sockets, require_private_container
from .tool_sessions import serve_sessions


def _endpoint(data):
    transport = data.get("transport", "http")
    if transport == "smtp":
        if data["mode"] != "outbox":
            raise ValueError("SMTP endpoints are outbox-only")
        return MailEndpoint(data["url"], data["sender"], data["recipient"], data.get("username"),
                            data.get("password_env"))
    if transport != "http":
        raise ValueError("Unsupported effect transport")
    return Endpoint(mode=data["mode"], method=data["method"], url=data["url"],
                    known_refusals=frozenset(data.get("known_refusals", ())))


def effect_config(path):
    config = json.loads(path.read_text())
    journal = EffectJournal(path.parent / config["journal"])
    endpoints = {name: _endpoint(data) for name, data in config["endpoints"].items()}
    return journal, config["authority"], EffectBroker(endpoints)


@contextmanager
def authority_lease(journal, authority):
    identifier = sha256(authority.encode()).hexdigest()
    path = Path(f"{journal.path}.{identifier}.authority.lock")
    with path.open("a") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise AuthorityBlocked("A controller already owns this checkpoint authority") from exc
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


class TCloneCheckpointStore:
    """Hold a persistent image and its current resident instance together."""

    def __init__(self, backend, ready, retained):
        self.backend = backend
        self.ready = ready
        self.retained = retained

    def _release(self, checkpoint, live):
        # Keep the resources if journal inspection fails. Deleting a possible
        # committed checkpoint on an ambiguous I/O failure loses durable state.
        retain = True
        try:
            try:
                retain = self.retained(checkpoint.name)
            except KeyError:
                retain = False
        finally:
            if retain:
                self.backend.retain(checkpoint)
                if live != checkpoint:
                    self.backend.discard(live)
            else:
                try:
                    if live != checkpoint:
                        self.backend.discard(live)
                finally:
                    self.backend.discard(checkpoint)

    @contextmanager
    def attach(self, checkpoint, *, restore=False):
        live = checkpoint
        try:
            with span("workspace_ready", "attach_checkpoint"):
                inspect = self.backend.inspect(checkpoint)
                require_private_container(inspect)
                self.backend.image_dir(checkpoint)
                if restore or not inspect["State"]["Running"]:
                    live = self.backend.restore(checkpoint)
                    require_private_container(self.backend.inspect(live))
                self.ready(live)
            yield live
        finally:
            self._release(checkpoint, live)

    @contextmanager
    def freeze(self, live):
        with span("checkpoint", "durable_checkpoint"):
            audit_sockets(self.backend, live)
            checkpoint = self.backend.clone(live, persistent=True, verify=True)
        # A live child of a disk-restored TClone source can still stop after
        # the synchronous image reports done. Use the durable image directly.
        with self.attach(checkpoint, restore=live.restored) as resident:
            yield checkpoint.name, resident


class TCloneEffects:
    def __init__(self, runtime, journal, authority, broker):
        self.runtime = runtime
        self.backend = runtime.backend
        self.journal = journal
        self.authority = authority
        self.store = TCloneCheckpointStore(self.backend, self._ready, self._retained)
        self.effects = EffectAuthority(journal, authority, broker, self.checkpoint_id, freeze=self.freeze)

    @classmethod
    def from_config(cls, runtime, path):
        return cls(runtime, *effect_config(path))

    @staticmethod
    def checkpoint_id(owner):
        return owner.durable_checkpoint

    check_isolation = staticmethod(require_private_container)

    def _ready(self, live):
        if self.runtime.services is not None:
            self.runtime.ready(live)
        else:
            audit_sockets(self.backend, live)

    def _retained(self, name):
        return self.journal.head(self.authority).checkpoint == name

    def _owner(self, name, live):
        owner = self.runtime.owner_type(self.backend, live)
        owner.durable_checkpoint = name
        return owner

    @contextmanager
    def freeze(self, owner):
        with self.store.freeze(owner.checkpoint) as (name, live):
            yield self._owner(name, live)

    @contextmanager
    def open(self, path):
        with authority_lease(self.journal, self.authority):
            try:
                current = self.journal.head(self.authority)
            except KeyError:
                with self.runtime.open(path) as root, self.freeze(root) as initial:
                    self.effects.open(initial)
                    yield initial
            else:
                with self.store.attach(Checkpoint(current.checkpoint), restore=True) as live:
                    yield self._owner(current.checkpoint, live)


@contextmanager
def application_authority(runtime, path, effect_config):
    if effect_config is None:
        with runtime.open(path) as initial:
            yield initial, None
    else:
        durable = TCloneEffects.from_config(runtime, effect_config)
        with durable.open(path) as initial:
            try:
                durable.effects.drain()
            except AuthorityBlocked:
                # Start the control plane so the harness can inspect receipts.
                pass
            yield initial, durable.effects


def serve_application(runtime, path, output, coordinator, effect_config=None):
    with application_authority(runtime, path, effect_config) as (initial, effects):
        with closing(coordinator(initial, effects=effects)) as authority:
            print(response_json({"ready": True}), flush=True)
            try:
                serve_sessions(authority, sys.stdin, sys.stdout)
            finally:
                with authority.read_head() as owner, runtime.fork(owner) as export:
                    export.save(output)
            if authority.cleanup_errors:
                raise RuntimeError(f"Checkpoint cleanup failed: {authority.cleanup_errors}")
