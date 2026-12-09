"""Private, persistent recordings of provider HTTP requests and responses."""

from base64 import b64decode, b64encode
from contextlib import closing
from dataclasses import asdict, dataclass
from difflib import SequenceMatcher, unified_diff
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
from time import monotonic
from urllib.error import HTTPError, URLError
from http.client import HTTPException

from tmerge.harness.reply_cache import digest_request


def chat_attempt_timeout(payload):
    request = json.loads(payload)
    return 130 if request.get("reasoning_effort") or request.get("thinking") else 65


# The provider uses these for tracing and cache routing. They are never part
# of an instruction, tool observation, conversation link, or sampling setting.
TRACE_METADATA = frozenset(("run_id", "trace_id", "request_id", "timestamp", "workspace_tmp_path", "allocated_id"))


def normalized(payload):
    value = json.loads(payload)
    value.pop("prompt_cache_key", None)
    if isinstance(value.get("metadata"), dict):
        metadata = {key: item for key, item in value["metadata"].items() if key not in TRACE_METADATA}
        if metadata:
            value["metadata"] = metadata
        else:
            value.pop("metadata")
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


@dataclass(frozen=True)
class Body:
    status: int
    content_type: str
    headers_s: float | None
    chunks: tuple
    elapsed_s: float = 0
    first_token_s: float | None = None
    error: str | None = None
    response_headers: tuple = ()
    transport_retries: int = 0


def event_data(body_type, frame):
    if "text/event-stream" in body_type:
        frame = b"\n".join(line[5:].strip() for line in frame.splitlines() if line.startswith(b"data:"))
    try:
        value = json.loads(frame)
        return value if isinstance(value, dict) else {}
    except (ValueError, UnicodeError):
        return {}


def token_frame(value):
    kind = value.get("type", "")
    delta = value.get("delta")
    if kind.endswith(".delta") and isinstance(delta, str):
        return bool(delta)
    if isinstance(delta, dict):
        return bool(delta.keys() & {"text", "thinking", "partial_json"})
    return any(any((choice.get("delta") or {}).get(key) for key in ("content", "reasoning_content", "tool_calls"))
               for choice in value.get("choices", ()))


def frames(stream, content_type):
    if "text/event-stream" not in content_type:
        yield stream.read()
        return
    frame = []
    for line in stream:
        frame.append(line)
        if not line.strip():
            yield b"".join(frame)
            frame.clear()
    if frame:
        yield b"".join(frame)


def capture(request, opener, *, headers=None, chunk=None, observe=None, timeout=150, secret=None):
    secret_bytes = secret.encode() if secret else None

    def clean(value):
        return value.replace(secret_bytes, b"[redacted]") if secret_bytes else value

    started = monotonic()
    status, content_type, header_time, first_token, parts = 0, "application/json", None, None, []
    response_headers = ()
    failure = None
    try:
        try:
            connection = opener(request, timeout=timeout)
        except HTTPError as error:
            connection = error
        with connection as response:
            header_time = monotonic() - started
            status = response.status
            content_type = response.headers.get("Content-Type", content_type)
            # Preserve useful response headers without storing cookies or auth material.
            response_headers = tuple((key, clean(value.encode()).decode()) for key, value in response.headers.items()
                                     if key.lower() in ("retry-after", "openai-processing-ms", "request-id", "x-request-id"))
            if headers is not None:
                headers(status, content_type, response_headers)
            if observe is not None:
                observe(header_time, "headers", (status, content_type, response_headers))
            for frame in frames(response, content_type):
                frame = clean(frame)
                received = monotonic() - started
                parts.append((received, frame))
                if first_token is None and "text/event-stream" in content_type and token_frame(event_data(content_type, frame)):
                    first_token = received
                if chunk is not None:
                    chunk(frame)
                if observe is not None:
                    observe(received, "chunk", (frame,))
    except (OSError, HTTPException) as error:
        reason = error.reason if isinstance(error, URLError) else error
        failure = "TimeoutError" if isinstance(reason, TimeoutError) else type(error).__name__
        if partial := getattr(error, "partial", b""):
            parts.append((monotonic() - started, clean(partial)))
    return Body(status, content_type, header_time, tuple(parts), monotonic() - started,
                first_token, failure, response_headers)


def pack(body):
    return {**asdict(body), "chunks": [(timestamp, b64encode(frame).decode()) for timestamp, frame in body.chunks]}


def unpack(data):
    return Body(**{**data, "chunks": tuple((timestamp, b64decode(frame, validate=True))
                                         for timestamp, frame in data["chunks"]),
                   "response_headers": tuple(map(tuple, data.get("response_headers", ())))})


class Recordings:
    def __init__(self, root, *, readonly=False):
        self.root = Path(root).expanduser().resolve()
        self.readonly = readonly
        if not readonly:
            self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        if self.root.stat().st_mode & 0o077:
            raise ValueError("The model recording directory must be private (chmod 700)")
        self.path = self.root / "model-io.sqlite"
        if not readonly:
            os.close(os.open(self.path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600))
        elif not self.path.is_file() or self.path.is_symlink():
            raise ValueError("The replay directory has no model recording database")
        if self.path.stat().st_mode & 0o077:
            raise ValueError("The model recording database must be private (chmod 600)")
        if readonly:
            with closing(self.connect()) as db:
                self.session_aliases = bool(db.execute(
                    "SELECT 1 FROM sqlite_master WHERE name='request_alias' AND type='table'"
                ).fetchone())
            return
        self.session_aliases = True
        with closing(self.connect()) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS recording (
                sample TEXT PRIMARY KEY, digest TEXT NOT NULL, route TEXT NOT NULL,
                model TEXT NOT NULL, request BLOB NOT NULL, response TEXT NOT NULL,
                usage TEXT NOT NULL, complete INTEGER NOT NULL)""")
            db.execute("CREATE INDEX IF NOT EXISTS lookup ON recording(digest, complete)")
            db.execute("CREATE INDEX IF NOT EXISTS nearby ON recording(route, model)")
            db.execute("CREATE TABLE IF NOT EXISTS request_alias ("
                       "sample TEXT PRIMARY KEY, digest TEXT NOT NULL)")
            db.execute("CREATE INDEX IF NOT EXISTS alias_digest ON request_alias(digest)")

    def connect(self):
        if self.readonly:
            return sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True, timeout=20)
        return sqlite3.connect(self.path, timeout=20)

    @staticmethod
    def digest(payload, route):
        return digest_request(normalized(payload), route=route)

    def save(self, route, payload, body, usage, *, digest=None, alias=None, usable=True):
        raw = payload.encode() if isinstance(payload, str) else payload
        key = digest or self.digest(raw, route)
        response = json.dumps(pack(body), separators=(",", ":"))
        sample = sha256(key.encode() + b"\0" + raw + b"\0" + response.encode()).hexdigest()
        with closing(self.connect()) as db, db:
            inserted = db.execute("INSERT OR IGNORE INTO recording VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                                  (sample, key, route, json.loads(raw).get("model", ""), raw, response,
                                   json.dumps(usage), int(usable and body.error is None and body.status != 0)))
            if alias is not None and alias != key:
                db.execute("INSERT OR IGNORE INTO request_alias VALUES (?, ?)", (sample, alias))
        return inserted.rowcount == 1

    def sample(self, digest, seed, index, *, alias=None):
        with closing(self.connect()) as db, db:
            db.execute("BEGIN")
            query = "FROM recording WHERE digest=? AND complete=1"
            key = digest
            count, = db.execute("SELECT COUNT(*) " + query, (key,)).fetchone()
            if not count and alias is not None and alias != digest and self.session_aliases:
                # New recordings also index transport-only session identifiers.
                # Legacy files take the exact route above and keep their behavior.
                key = alias
                query = ("FROM recording JOIN request_alias USING(sample) "
                         "WHERE request_alias.digest=? AND recording.complete=1")
                count, = db.execute("SELECT COUNT(*) " + query, (key,)).fetchone()
            if not count:
                return None
            offset = int(sha256(f"{seed}:{key}".encode()).hexdigest(), 16)
            response, = db.execute("SELECT recording.response " + query +
                                   " ORDER BY recording.rowid LIMIT 1 OFFSET ?",
                                   (key, (offset + index) % count)).fetchone()
        return unpack(json.loads(response))

    def diagnostic(self, route, payload, digest):
        body = normalized(payload)
        model = json.loads(body).get("model", "")
        with closing(self.connect()) as db:
            candidates = db.execute("SELECT digest, request FROM recording WHERE route=? AND model=? AND complete=1 "
                                    "GROUP BY digest ORDER BY rowid DESC LIMIT 256", (route, model)).fetchall()
            if not candidates:
                candidates = db.execute("SELECT digest, request FROM recording WHERE route=? AND complete=1 "
                                        "GROUP BY digest ORDER BY rowid DESC LIMIT 256", (route,)).fetchall()
        if not candidates:
            return "No recorded requests for this route."
        # Bound the similarity scan. Write the full diff only to the private store.
        requested = json.dumps(json.loads(body), indent=2, sort_keys=True).splitlines(keepends=True)
        def compare(item):
            lines = json.dumps(json.loads(normalized(item[1])), indent=2, sort_keys=True).splitlines(keepends=True)
            score = SequenceMatcher(None, requested[:300], lines[:300]).ratio()
            return score, item[0], lines
        _, nearest, lines = max(map(compare, candidates), key=lambda item: item[0])
        path = self.root / f"miss-{digest}.diff"
        with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600), "w") as output:
            output.writelines(unified_diff(lines, requested, fromfile=nearest, tofile=digest))
        return f"Nearest recording {nearest}, private diff at {path}"

    def backfill(self, paths):
        imported = 0
        for path in paths:
            with path.open() as journal:
                for line in journal:
                    try:
                        row = json.loads(line)
                    except ValueError:
                        continue
                    if not isinstance(row, dict) or row.get("event") != "provider-http-recording":
                        continue
                    request = b64decode(row["request_base64"], validate=True)
                    imported += self.save(row["route"], request, unpack(row["response"]), row["usage"],
                                          usable=row.get("usable", True))
        return imported
