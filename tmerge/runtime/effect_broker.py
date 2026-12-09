"""Broker effects named by the harness while application containers stay offline."""

from base64 import b64encode
from contextlib import contextmanager
from dataclasses import dataclass
import fcntl
from hashlib import sha256
from pathlib import Path
import socket
import ssl
import sqlite3
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from tmerge.gateway import AuthorityBlocked, PublicationIndeterminate

from .effect_journal import EffectIntent, EffectNotSent, JournalHead, PublicationChanged
from .replay import response_json, run_segmented_trace
from .lifecycle import span, timed
from .smtp_outbox import MailEndpoint


MAX_BODY = 1024 * 1024
MODES = {"external-read": "read", "external-defer": "outbox", "external-barrier": "barrier"}


@dataclass(frozen=True)
class Endpoint:
    mode: str
    method: str
    url: str
    known_refusals: frozenset[int] = frozenset()

    def __post_init__(self):
        url = urlsplit(self.url)
        loopback = url.hostname in ("127.0.0.1", "::1")
        if (not url.hostname or url.username or url.password or url.fragment
                or not (url.scheme == "https" or url.scheme == "http" and loopback)):
            raise ValueError("Use a fixed HTTPS endpoint or a loopback HTTP endpoint")
        if self.mode == "read" and self.method in ("GET", "HEAD"):
            return
        if self.mode not in ("outbox", "barrier") or self.method not in ("POST", "PUT", "PATCH", "DELETE"):
            raise ValueError("The HTTP method is incompatible with the effect mode")

    @property
    def identity(self):
        return [self.mode, self.method, self.url, sorted(self.known_refusals)]


class NoRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class EffectBroker:
    """Default-deny HTTP and SMTP access for trusted tool endpoint declarations."""

    def __init__(self, endpoints, *, timeout=10):
        self.endpoints = dict(endpoints)
        self.timeout = timeout
        self.opener = build_opener(ProxyHandler({}), NoRedirects())

    def _resolve(self, mode, name):
        endpoint = self.endpoints.get(name)
        if endpoint is None or endpoint.mode != mode:
            raise PermissionError("This external effect is outside the configured endpoint policy")
        return endpoint

    @staticmethod
    def _body(payload):
        body = response_json(payload).encode()
        if len(body) > MAX_BODY:
            raise ValueError("External effect payload exceeds the size limit")
        return body

    def intent(self, mode, name, payload):
        endpoint = self._resolve(mode, name)
        self._body(payload)
        if isinstance(endpoint, MailEndpoint):
            endpoint.message(payload, "0" * 64, MAX_BODY)
        return EffectIntent(mode, {"endpoint": name, "identity": endpoint.identity, "body": payload})

    def read(self, name):
        with span("http_read", "read_receipt"):
            return self._exchange(self._resolve("read", name))

    def _exchange(self, endpoint, request_body=None, key=None):
        headers = {"Accept": "*/*"}
        if request_body is not None:
            headers["Content-Type"] = "application/json"
        if key is not None:
            headers["Idempotency-Key"] = key
        req = Request(endpoint.url, data=request_body, headers=headers, method=endpoint.method)
        try:
            response = self.opener.open(req, timeout=self.timeout)
        except HTTPError as exc:
            response = exc
        except URLError as exc:
            if isinstance(exc.reason, (ConnectionRefusedError, socket.gaierror, ssl.SSLCertVerificationError)):
                raise EffectNotSent("The endpoint connection failed before sending the request") from exc
            raise
        with response:
            body = response.read(MAX_BODY + 1)
            if len(body) > MAX_BODY:
                raise ValueError("External response exceeds the size limit")
            return {"status": response.code, "content_type": response.headers.get("Content-Type"),
                    "etag": response.headers.get("ETag"), "body_base64": b64encode(body).decode("ascii")}

    def _send(self, endpoint, body, key):
        if isinstance(endpoint, MailEndpoint):
            with span("smtp_delivery", "send_and_receive"):
                return endpoint.deliver(body, key, timeout=self.timeout, limit=MAX_BODY), True
        with span("http_delivery", "send_and_receive"):
            receipt = self._exchange(endpoint, self._body(body), key)
        known = 200 <= receipt["status"] < 300 or receipt["status"] in endpoint.known_refusals
        return receipt, known

    @staticmethod
    @contextmanager
    def _lease(journal, authority):
        suffix = sha256(authority.encode()).hexdigest()
        path = Path(f"{journal.path}.{suffix}.delivery.lock")
        with path.open("a") as handle:
            with span("idle_wait", "outbox_lease"):
                fcntl.flock(handle, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(handle, fcntl.LOCK_UN)

    @timed("outbox_flush")
    def drain(self, journal, authority, *, through_generation=None):
        """Deliver committed intents and leave ambiguous outcomes fenced."""
        with self._lease(journal, authority):
            journal.recover_interrupted(authority)
            while delivery := journal.claim_next(authority, through_generation=through_generation):
                try:
                    named = delivery.payload
                    endpoint = self._resolve(delivery.mode, named["endpoint"])
                    if endpoint.identity != named["identity"]:
                        raise PermissionError("The declared endpoint changed after publication")
                    receipt, known = self._send(endpoint, named["body"], delivery.key)
                except EffectNotSent as exc:
                    journal.return_pending(delivery)
                    raise AuthorityBlocked(f"Pending delivery of {delivery.key}") from exc
                except Exception as exc:
                    journal.settle(delivery, known=False, receipt={"reason": type(exc).__name__})
                    raise AuthorityBlocked(f"Indeterminate delivery of {delivery.key}") from exc
                journal.settle(delivery, known=known, receipt=receipt)
                if not known:
                    raise AuthorityBlocked(f"Indeterminate delivery of {delivery.key}")


class EffectExecutor:
    """Keep ordered tool observations and buffer writes during private execution."""

    def __init__(self, broker, execute):
        self.broker = broker
        self.execute = execute

    def _invoke(self, call):
        if call.name == "external-read":
            response = self.broker.read(*call.args)
            status = response["status"]
            if status == 429 or 500 <= status < 600:
                raise AuthorityBlocked(f"External observation is temporarily unavailable (HTTP {status})")
            return response
        return self._intent_receipt(self.broker.intent(MODES[call.name], *call.args))

    @staticmethod
    def _intent_receipt(intent):
        digest = sha256(response_json(intent.payload).encode()).hexdigest()
        return {"queued": True, "intent": digest}

    def intents(self, calls, responses):
        intents = []
        for call, recorded in zip(calls, responses, strict=True):
            if call.name in ("external-defer", "external-barrier"):
                intent = self.broker.intent(MODES[call.name], *call.args)
                if self._intent_receipt(intent) != recorded:
                    raise PermissionError("External intent changed before publication")
                intents.append(intent)
        return tuple(intents)

    def __call__(self, owner, calls, expected=None):
        return run_segmented_trace(calls, expected, lambda call: call.name in MODES, self._invoke,
                                   lambda batch, wanted: self.execute(owner, batch, wanted))


class EffectAuthority:
    """Bind one coordinator to a journal and a durable checkpoint provider."""

    def __init__(self, journal, authority, broker, checkpoint_id, *, freeze=None):
        self.journal = journal
        self.authority = authority
        self.broker = broker
        self.checkpoint_id = checkpoint_id
        self.freeze = freeze

    def open(self, owner):
        checkpoint = self.checkpoint_id(owner)
        current = self.journal.initialize(self.authority, checkpoint)
        if current.checkpoint != checkpoint:
            raise AuthorityBlocked("Reopen the checkpoint recorded by the effect journal")
        return current.generation

    def executor(self, execute):
        return EffectExecutor(self.broker, execute)

    def check_publication(self):
        try:
            self.journal.check_publication(self.authority)
        except (OSError, sqlite3.Error) as exc:
            raise AuthorityBlocked("Could not check the effect publication fence") from exc

    def publish(self, publication, generation, old_owner, owner, intents):
        expected = JournalHead(generation, self.checkpoint_id(old_owner))
        checkpoint = self.checkpoint_id(owner)
        try:
            self.journal.publish(self.authority, publication, expected, checkpoint, intents)
        except PublicationChanged as exc:
            raise PublicationIndeterminate("The durable checkpoint authority changed. Reopen the authority.") from exc
        except (OSError, sqlite3.Error) as exc:
            try:
                committed = self.journal.confirm_publication(self.authority, publication, expected, checkpoint, intents)
            except (OSError, sqlite3.Error, PublicationChanged) as uncertain:
                raise PublicationIndeterminate("The durable publication could not be verified. Reopen the authority.") from uncertain
            if not committed:
                raise AuthorityBlocked("The journal verified that the publication did not commit") from exc

    def publication_generation(self, publication):
        try:
            return self.journal.publication_generation(self.authority, publication)
        except (OSError, sqlite3.Error) as exc:
            raise AuthorityBlocked("The effect journal could not verify the publication") from exc

    def drain(self, *, through_generation=None):
        try:
            self.broker.drain(self.journal, self.authority, through_generation=through_generation)
        except (OSError, sqlite3.Error) as exc:
            raise AuthorityBlocked("The effect dispatcher could not verify delivery") from exc

    def receipts(self, publication):
        try:
            return self.journal.receipts(self.authority, publication)
        except (OSError, sqlite3.Error) as exc:
            raise AuthorityBlocked("The effect journal could not return receipts") from exc
