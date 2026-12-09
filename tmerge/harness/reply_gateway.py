"""Provider policy shared by the custom relay and the loopback harness gateway."""

from collections import Counter
from contextlib import closing, contextmanager, nullcontext
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import re
from pathlib import Path
import sqlite3
from threading import Event, Lock
from time import monotonic
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import UUID, uuid4

from tmerge.runtime.lifecycle import mark
from tmerge.runtime.model_schema import tool_schema_hash
from tmerge.runtime.socket_listener import socket_listener

from tmerge.harness.recordings import Body, Recordings, capture, event_data, normalized
from tmerge.harness.reply_cache import GenerationStopped, LiveReply, digest_request
from tmerge.harness.spend_limit import FundingLimit, SpendLimit, request_reservation


REQUEST_HEADERS = frozenset(("anthropic-version", "anthropic-beta",
                             "openai-organization", "openai-project", "openai-beta", "user-agent"))
VERSION_HEADERS = ("anthropic-version", "anthropic-beta", "openai-beta")
CAPS = {"/v1/responses": "max_output_tokens", "/v1/messages": "max_tokens",
        "/v1/chat/completions": "max_completion_tokens"}
COUNT = "/v1/messages/count_tokens"

# Published token rates used for admission. Unknown models are refused.
# https://developers.openai.com/api/docs/pricing
RATES = {
    "gpt-5.4-nano": (.20, .020, 1.25),
    "gpt-5.4-mini": (.75, .075, 4.50),
    "gpt-5.4": (2.50, .25, 15.0),
    "gpt-5.5": (5.0, .50, 30.0),
    "gpt-6-astra": (10.0, 1.0, 50.0),
}
CHAT_CACHE_WRITE_RATES = {"gpt-6-astra": 12.50}


class NoRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class ReplyInvariantError(ValueError):
    """The gateway could not honor its reply delivery contract."""


class ReplayMiss(RuntimeError):
    def __init__(self, message, digest=None, *, capture_ceiling=None):
        super().__init__(message)
        self.digest = digest
        self.capture_ceiling = capture_ceiling


def report_miss(error, *, run_id=None, branch=None):
    if error.digest is not None:
        print(json.dumps({"event": "provider-replay-miss", "digest": error.digest, "message": str(error),
                          "capture_ceiling_usd": error.capture_ceiling, "run_id": run_id, "branch": branch}),
              flush=True)


def usage_of(body):
    usage, model = {}, None
    for _, frame in body.chunks:
        event = event_data(body.content_type, frame)
        payload = event.get("response", event.get("message", event))
        if not isinstance(payload, dict):
            continue
        if payload.get("model"):
            model = payload["model"]
        if isinstance(payload.get("usage"), dict):
            usage.update(payload["usage"])
        delta = event.get("delta")
        if ((isinstance(delta, dict) and delta.get("stop_reason") == "max_tokens")
                or payload.get("stop_reason") == "max_tokens"
                or (payload.get("incomplete_details") or {}).get("reason") == "max_output_tokens"
                or any(choice.get("finish_reason") == "length" for choice in payload.get("choices", ()))):
            usage["output_limit_reached"] = True
    for old, new in (("prompt_tokens", "input_tokens"), ("completion_tokens", "output_tokens"),
                     ("prompt_tokens_details", "input_tokens_details")):
        if old in usage:
            usage[new] = usage[old]
    return model, usage


def provider_rates(model, total_input):
    for prefix, rates in RATES.items():
        if model == prefix or model.startswith(prefix + "-"):
            return (*rates, None)
    # https://platform.claude.com/docs/en/about-claude/pricing
    if model in ("claude-opus-4-8", "sonnet"):
        # The alias is resolved by the client. Reserve at the higher supported rate.
        return 5, .50, 25, 2
    if model.startswith("claude-sonnet-5-5"):
        return 2, .10, 10, 2
    if model.startswith("claude-haiku-5-5"):
        return (.5, .05, 2.5, 2) if total_input > 100_000 else (.1, .01, .5, 2)
    return None


def usage_cost(record):
    model, usage = record.get("model_id") or "", record.get("usage") or {}
    inputs, outputs = usage.get("input_tokens"), usage.get("output_tokens")
    if type(inputs) is not int or type(outputs) is not int:
        return None
    hits, writes = usage.get("cache_read_input_tokens", 0), usage.get("cache_creation_input_tokens", 0)
    rates = provider_rates(model, inputs + hits + writes)
    if rates is None:
        return None
    input_rate, cached_rate, output_rate, write_multiplier = rates
    if write_multiplier is None:
        details = usage.get("input_tokens_details") or {}
        cached = details.get("cached_tokens") or 0
        written = details.get("cache_write_tokens") or 0
        write_rate = next((rate for prefix, rate in CHAT_CACHE_WRITE_RATES.items()
                           if model == prefix or model.startswith(prefix + "-")), input_rate)
        scale_in, scale_out = (2, 1.5) if inputs > 272_000 else (1, 1)
        return (scale_in * (input_rate * (inputs - cached - written) + cached_rate * cached + write_rate * written)
                + scale_out * output_rate * outputs) / 10**6
    creation = usage.get("cache_creation") or {}
    short = creation.get("ephemeral_5m_input_tokens", 0)
    return (input_rate * (inputs + short * 1.25 + (writes - short) * write_multiplier)
            + cached_rate * hits + output_rate * outputs) / 10**6


def route_path(route):
    return route.split("\n", 1)[0].split("?", 1)[0]


CODEX_TRACE_KEYS = frozenset(("session_id", "thread_id", "turn_id", "root_turn_id", "window_id",
                              "context_window_id", "turn_started_at_unix_ms", "x-codex-window-id"))


def normalize_claude_session(body):
    metadata = body.get("metadata")
    identifier = metadata.get("user_id") if isinstance(metadata, dict) else None
    if not isinstance(identifier, str):
        return False
    try:
        parts = json.loads(identifier)
        if (not isinstance(parts, dict) or parts.keys() != {"device_id", "account_uuid", "session_id"}
                or not all(isinstance(item, str) for item in parts.values())):
            return False
        UUID(parts["session_id"])
    except (ValueError, TypeError):
        return False
    del parts["session_id"]
    metadata["user_id"] = json.dumps(parts, sort_keys=True, separators=(",", ":"))
    return True


def normalize_codex_session(body):
    metadata, items = body.get("client_metadata"), body.get("input")
    if (not isinstance(metadata, dict) or "x-codex-installation-id" not in metadata
            or not isinstance(items, list) or any(not isinstance(item, dict) or item.get("type") == "item_reference"
                                                  for item in items)
            or any(body.get(key) is not None for key in ("previous_response_id", "conversation"))):
        return False
    trace = metadata.get("x-codex-turn-metadata")
    if not isinstance(trace, str):
        return False
    try:
        detail = json.loads(trace)
    except ValueError:
        return False
    if not isinstance(detail, dict):
        return False
    body["client_metadata"] = {key: value for key, value in metadata.items() if key not in CODEX_TRACE_KEYS}
    body["client_metadata"]["x-codex-turn-metadata"] = json.dumps(
        {key: value for key, value in detail.items() if key not in CODEX_TRACE_KEYS},
        sort_keys=True, separators=(",", ":"),
    )
    for item in items:
        # Only fully supplied client text messages qualify. Provider output
        # items and tool call IDs can link other records in this request.
        identifier, content = item.get("id"), item.get("content")
        if (item.get("type") == "message" and item.get("role") in ("developer", "system", "user")
                and isinstance(identifier, str) and re.fullmatch(r"msg_[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}", identifier)
                and isinstance(content, list) and content
                and all(isinstance(part, dict) and part.get("type") == "input_text" for part in content)):
            del item["id"]
    # Codex uses the session/thread UUID as its cache routing key. Preserve
    # independently chosen cache keys and all model-visible values.
    cache_key = body.get("prompt_cache_key")
    if (isinstance(cache_key, str)
            and cache_key in (metadata.get("session_id"), detail.get("thread_id"))):
        del body["prompt_cache_key"]
    return True


def live_run_key(route, payload, exact):
    normalizer = {"/v1/messages": normalize_claude_session, "/v1/responses": normalize_codex_session}.get(
        route_path(route))
    if normalizer is None:
        return exact
    body = json.loads(payload)
    if not normalizer(body):
        return exact
    # Leave identifiers on the wire and keep the original digest on tape.
    return digest_request(normalized(json.dumps(body)), route=route)


def draft_request_key(route, payload):
    body = json.loads(payload)
    if route_path(route) == "/v1/messages":
        normalize_claude_session(body)
    elif route_path(route) == "/v1/responses":
        normalize_codex_session(body)
    canonical = json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return digest_request(canonical, route=route), canonical


def reservation(route, payload):
    path, body = route_path(route), json.loads(payload)
    amount = body.get(CAPS[path])
    if type(amount) is not int or amount < 1:
        raise FundingLimit("A paid request requires an explicit positive output-token cap")
    if any(body.get(key) is not None for key in ("previous_response_id", "conversation", "context_management")):
        raise FundingLimit("A paid request must include its full stateless context")
    if body.get("n", 1) != 1:
        raise FundingLimit("A paid request may request only one completion")
    if path == "/v1/chat/completions":
        return request_reservation(payload, RATES, cache_write_rates=CHAT_CACHE_WRITE_RATES)
    # Only text can be bounded by the serialized input size. The client bridge exposes text-only tools and supply full conversation state.
    def text_only(value):
        if isinstance(value, dict):
            return (value.get("type") not in {"image", "image_url", "input_image", "input_audio",
                                             "input_file", "document", "audio", "server_tool_use"}
                    and all(map(text_only, value.values())))
        return not isinstance(value, list) or all(map(text_only, value))

    def client_tool(tool):
        kind = tool.get("type", "custom")
        if path == "/v1/responses" and kind == "namespace":
            nested = tool.get("tools")
            return isinstance(nested, list) and bool(nested) and all(
                entry.get("type") in ("function", "custom") for entry in nested)
        return kind in ("function", "custom")

    tools = body.get("tools") or ()
    if (not text_only(body)
            or not all(map(client_tool, tools))):
        raise FundingLimit("This budget gateway supports only text and client-side tools")
    size = len(payload.encode() if isinstance(payload, str) else payload)
    prompt = 2 * size + 4096
    rates = provider_rates(body["model"], prompt)
    if rates is None:
        raise FundingLimit("No approved rate for this model")
    input_rate, _, output_rate, write = rates
    scale_in, scale_out = ((write or 2), 1.5) if prompt > 272_000 else ((write or 1), 1)
    return (prompt * input_rate * scale_in + amount * output_rate * scale_out) / 10**6


def stub_reply(route, payload):
    body = json.loads(payload)
    model = body.get("model", "stub")
    path = route_path(route)
    if path == "/v1/chat/completions":
        output = {"model": model, "choices": [{"message": {"content": '{"tool":"done","arguments_json":"{}"}'},
                                              "finish_reason": "stop"}],
                  "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}}
    elif path == COUNT:
        output = {"input_tokens": 0}
    else:
        output = {"type": "error", "error": {"type": "invalid_request_error",
                                            "message": "Stub provider reached. No model inference was dispatched."}}
        return Body(400, "application/json", 0, ((0, json.dumps(output).encode()),))
    return Body(200, "application/json", 0, ((0, json.dumps(output).encode()),))


def wait_for_delivery(started, offset, stop):
    deadline = started + offset
    if stop.wait(max(0, deadline - monotonic())):
        raise GenerationStopped
    if monotonic() < deadline:
        raise ReplyInvariantError("Provider reply delivery attempted before its recorded deadline")


def terminal_frame(content_type, frame):
    event = event_data(content_type, frame)
    return (event.get("type") in ("message_stop", "response.completed", "response.incomplete", "response.failed")
            or any(line.strip() == b"data: [DONE]" for line in frame.splitlines()))


def deliver(body, started, *, headers=None, chunk=None, stop=None, skip_chunks=0):
    stop = Event() if stop is None else stop
    if headers is not None:
        wait_for_delivery(started, body.headers_s or 0, stop)
        headers(body.status, body.content_type, body.response_headers)
    if chunk is not None:
        terminal = "text/event-stream" not in body.content_type
        for offset, frame in body.chunks[skip_chunks:]:
            terminal = terminal or terminal_frame(body.content_type, frame)
            if terminal:
                offset = max(offset, body.elapsed_s)
            wait_for_delivery(started, offset, stop)
            chunk(frame)
    wait_for_delivery(started, body.elapsed_s, stop)


def deliver_shared(reply, started, *, headers, chunk, stop):
    stop = Event() if stop is None else stop
    index = sent_chunks = 0
    content_type = "application/json"
    terminal = False
    while True:
        event, response = reply.read(index, stop)
        if event is None:
            # Some transports only have a complete body. Streaming routes
            # also hold terminal frames until the original call is settled.
            deliver(response, started, headers=headers, chunk=chunk, stop=stop, skip_chunks=sent_chunks)
            return response
        offset, kind, values = event
        wait_for_delivery(started, offset, stop)
        if kind == "headers":
            content_type = values[1]
            if headers is not None:
                headers(*values)
                headers = None
        elif chunk is not None:
            terminal = terminal or "text/event-stream" not in content_type or terminal_frame(content_type, values[0])
            if not terminal:
                chunk(*values)
                sent_chunks += 1
        index += 1




class InferenceRun:
    def __init__(self, store=None, *, mode="live", seed=0, spend=None):
        if mode not in ("live", "replay") or (mode == "replay" and store is None):
            raise ValueError("Replay requires a recording")
        self.store, self.mode, self.seed, self.spend = store, mode, seed, spend
        self.occurrences = Counter()
        self.replies = {}
        self.lock = Lock()
        self.stopped = Event()
        self.missing = Event()
        self.counts, self.costs = Counter(), Counter()

    def fail_reply_audit(self, error):
        self.stopped.set()
        print(json.dumps({"event": "model-io-invariant-violation", "reply_invariant_error": str(error)}), flush=True)

    @property
    def payable(self):
        return self.mode == "live"

    def summary(self):
        with self.lock:
            return {"event": "model-io-summary", "mode": self.mode,
                    **{field: self.counts[field] for field in (
                        "hits", "misses", "live_calls", "first_sent_calls", "shared_reply_calls",
                        "transport_retries", "unresolved_live_costs", "reused_draft_replies")},
                    "replayed_cost_usd": self.costs["replay"], "billed_cost_usd": self.costs["live"],
                    "shared_cost_usd": self.costs["shared"]}

    def execute(self, route, payload, live, *, run_id=None, branch=None, stop=None,
                headers=None, chunk=None, observes_stream=False, retry_timeout=False):
        if retry_timeout and (observes_stream or headers is not None or chunk is not None):
            raise ValueError("A transport retry requires buffering the complete response")
        started = monotonic()
        if self.stopped.is_set():
            raise FundingLimit("Model delivery stopped after a spend or output limit")
        if self.missing.is_set():
            raise ReplayMiss("Replay stopped after the first missing recording")
        if stop is not None and stop.is_set():
            raise GenerationStopped
        model_call = route_path(route) != COUNT
        key = Recordings.digest(payload, route)
        shared_key = live_run_key(route, payload, key)
        if self.mode == "replay":
            with self.lock:
                occurrence = run_id, branch, key
                index = self.occurrences[occurrence]
                self.occurrences[occurrence] += 1
            response = self.store.sample(key, self.seed, index, alias=shared_key)
            with self.lock:
                if self.missing.is_set():
                    raise ReplayMiss("Replay stopped after the first missing recording")
                self.counts["hits" if response is not None else "misses"] += 1
                if response is None:
                    self.missing.set()
            if response is None:
                try:
                    ceiling = reservation(route, payload) if model_call else None
                except FundingLimit:
                    ceiling = None
                raise ReplayMiss(f"Missing model recording {key}. {self.store.diagnostic(route, payload, key)}",
                                 key, capture_ceiling=ceiling)
            self.account(response, payload, "replay", model_call)
            deliver(response, started, headers=headers, chunk=chunk, stop=stop)
            return response, "replay", key

        def attempt(publish=None, *, timed_out=None):
            token = None
            with self.lock:
                if self.stopped.is_set():
                    raise FundingLimit("Model delivery has stopped")
                if model_call and self.spend is not None:
                    try:
                        token = self.spend.reserve(reservation(route, payload))
                    except FundingLimit:
                        self.stopped.set()
                        raise
                self.counts["live_calls"] += 1
                self.counts["first_sent_calls"] += int(model_call)
                self.counts["transport_retries"] += int(timed_out is not None)
            retry_started = monotonic()
            response = live(publish) if observes_stream else live()
            if timed_out is not None:
                offset = retry_started - started
                response = replace(response, elapsed_s=offset + response.elapsed_s,
                                   headers_s=None if response.headers_s is None else offset + response.headers_s,
                                   first_token_s=None if response.first_token_s is None else offset + response.first_token_s,
                                   chunks=tuple((offset + when, frame) for when, frame in response.chunks),
                                   transport_retries=1)
            model, usage = usage_of(response)
            cost = usage_cost({"model_id": model or json.loads(payload).get("model"), "usage": usage}) if model_call else None
            limit = json.loads(payload).get(CAPS.get(route_path(route), ""))
            outputs = usage.get("output_tokens")
            fault = type(limit) is int and type(outputs) is int and outputs > limit
            with self.lock:
                if token is not None:
                    self.spend.settle(token, cost)
                if model_call:
                    self.costs["live"] += cost or 0
                    self.counts["unresolved_live_costs"] += int(cost is None)
                if fault or (self.spend is not None and self.spend.breached):
                    self.stopped.set()
            if self.store is not None and 200 <= response.status < 300:
                try:
                    self.store.save(route, payload, response, usage, digest=key, alias=shared_key, usable=not fault)
                except (OSError, sqlite3.Error):
                    self.stopped.set()
                    raise FundingLimit("Could not save the provider recording") from None
            return response

        def generate(publish):
            response = attempt(publish)
            if (retry_timeout and response.error == "TimeoutError" and not self.stopped.is_set()
                    and (stop is None or not stop.is_set())):
                return attempt(timed_out=response)
            return response

        with self.lock:
            roster_key = run_id, shared_key
            shared = self.replies.get(roster_key)
            first = shared is None
            if first:
                shared = self.replies[roster_key] = LiveReply()
        if first:
            try:
                response = generate(shared.publish)
            except BaseException as error:
                shared.finish(error=error)
                raise
            shared.finish(response)
            return response, "live", key
        response = deliver_shared(shared, started, headers=headers, chunk=chunk, stop=stop)
        self.account(response, payload, "shared", model_call)
        return response, "shared", key

    def account(self, response, payload, source, model_call):
        if model_call:
            model, usage = usage_of(response)
            cost = usage_cost({"model_id": model or json.loads(payload).get("model"), "usage": usage})
            with self.lock:
                self.costs[source] += cost or 0
                if source == "shared":
                    self.counts["shared_reply_calls"] += 1


def add_policy_arguments(parser):
    recordings = parser.add_mutually_exclusive_group()
    recordings.add_argument("--record", type=Path, metavar="DIR", help="Save model requests and replies to a private directory")
    recordings.add_argument("--replay", type=Path, metavar="DIR", help="Use recorded replies offline")
    parser.add_argument("--max-usd", type=float, metavar="N", help="Optional maximum spend for this run")


def make_run(parser, args):
    if args.replay is not None and args.max_usd is not None:
        parser.error("--max-usd applies only to live calls")
    try:
        spend = SpendLimit(args.max_usd) if args.max_usd is not None else None
        directory = args.replay or args.record
        store = Recordings(directory, readonly=args.replay is not None) if directory is not None else None
    except (OSError, ValueError, sqlite3.Error) as error:
        parser.error(str(error))
    return InferenceRun(store, mode="replay" if args.replay is not None else "live", spend=spend)


def close_run(run):
    print(json.dumps(run.summary()), flush=True)
    if run.spend is not None:
        print(json.dumps({"event": "spend-limit", **run.spend.status()}), flush=True)


def annotate_event(event, run):
    if event.get("event") != "run-result":
        return event
    return {**event, "mode": run.mode, "success": event.get("success", False) and not run.stopped.is_set()}


@contextmanager
def record_harness(run, run_id, branch, upstream, *, affinity=None, open_request=None, credential=None,
                   response_cap=None, draft_replies=None, handoff_stage=None, handoff_trace=None,
                   capture_native_history=False, native_wire_guard=None):
    """Start a scoped HTTP gateway. Provider credentials never enter recordings."""
    records, lock = [], Lock()
    opener = build_opener(NoRedirects()).open if open_request is None else open_request
    upstream = upstream.rstrip("/")

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            path = urlsplit(self.path)
            if (path.path not in {*CAPS, COUNT} or path.netloc or path.scheme):
                self.send_error(404)
                return
            trace_id = uuid4().hex if handoff_trace is not None else None
            mark(handoff_trace, "gateway_request_enter", request=trace_id, route=path.path)
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 16 * 1024 * 1024:
                self.send_error(413)
                return
            payload = self.rfile.read(length)
            try:
                body = json.loads(payload)
                if not isinstance(body, dict):
                    raise ValueError("Expected a JSON object")
            except ValueError:
                self.send_error(400, "Expected a JSON request body")
                return
            if native_wire_guard is not None and not native_wire_guard(body):
                self.send_error(400, "Pinned client changed retained transcript")
                return
            model_call = path.path != COUNT
            if ((run.payable or run.store.session_aliases)
                    and path.path == "/v1/messages" and isinstance(body.get("messages"), list)):
                # This optional Anthropic directive prunes the supplied history server-side.
                # Retain the full client transcript for bounded, stateless common replies.
                if body.pop("context_management", None) is not None:
                    payload = json.dumps(body, separators=(",", ":")).encode()
            if model_call and (affinity is not None or response_cap is not None):
                if affinity is not None and path.path == "/v1/responses":
                    body.setdefault("prompt_cache_key", affinity)
                if response_cap is not None:
                    cap = CAPS[path.path]
                    body[cap] = min(body.get(cap) or response_cap, response_cap)
                payload = json.dumps(body, separators=(",", ":")).encode()
            route = self.path + "".join(f"\n{name}={self.headers[name]}" for name in VERSION_HEADERS
                                        if self.headers.get(name))
            sent, disconnected = False, False
            terminal_frames = []

            def write(action):
                nonlocal disconnected
                if not disconnected:
                    try:
                        action()
                    except (BrokenPipeError, ConnectionResetError):
                        # Continue reading provider usage and the full response for the tape.
                        disconnected = True

            def headers(status, content_type, response_headers):
                nonlocal sent
                def send():
                    self.send_response(status)
                    self.send_header("Content-Type", content_type)
                    for key, value in response_headers:
                        self.send_header(key, value)
                    self.end_headers()
                    self.wfile.flush()
                write(send)
                mark(handoff_trace, "gateway_headers_flushed", request=trace_id, status=status)
                sent = True

            def chunk(output):
                def send():
                    if not run.stopped.is_set():
                        self.wfile.write(output)
                        self.wfile.flush()
                write(send)

            def live(publish):
                outgoing = {key: value for key, value in self.headers.items() if key.lower() in REQUEST_HEADERS}
                secret = credential() if credential is not None else None
                if credential is not None:
                    if not secret:
                        raise FundingLimit("The provider API key is missing")
                    if secret.encode() in payload:
                        raise FundingLimit("The request body contains the configured API key")
                    if path.path.startswith("/v1/messages"):
                        outgoing["x-api-key"] = secret
                    else:
                        outgoing["Authorization"] = f"Bearer {secret}"
                outgoing.update({"Content-Type": "application/json", "Accept-Encoding": "identity"})
                request = Request(upstream + self.path, data=payload, headers=outgoing)
                stream_type = None
                exceeded = False
                limit = json.loads(payload).get(CAPS.get(path.path, ""))

                def observe(offset, kind, values):
                    nonlocal stream_type, exceeded
                    if kind == "headers":
                        if "text/event-stream" in values[1]:
                            stream_type = values[1]
                            if publish is not None:
                                publish(offset, kind, values)
                            headers(*values)
                        return
                    if stream_type is None or exceeded:
                        return
                    frame, = values
                    _, reported = usage_of(Body(200, stream_type, None, ((0, frame),)))
                    count = reported.get("output_tokens")
                    exceeded = type(limit) is int and type(count) is int and count > limit
                    if exceeded:
                        return
                    if terminal_frames or terminal_frame(stream_type, frame):
                        terminal_frames.append(frame)
                        return
                    if publish is not None:
                        publish(offset, kind, values)
                    chunk(frame)

                return capture(request, opener, observe=observe, secret=secret)

            usage, reuse, entry = {}, None, None
            started = monotonic()
            mark(handoff_trace, "gateway_request_ready", request=trace_id)
            try:
                auxiliary = not bool(body.get("tools"))
                response = None
                if model_call and draft_replies is not None and handoff_stage == "handoff":
                    digest, canonical = draft_request_key(route, payload)
                    response, reuse = draft_replies.match(digest, canonical, auxiliary=auxiliary)
                    if response is not None:
                        source = "draft-reuse"
                        with run.lock:
                            run.counts["reused_draft_replies"] += int(not auxiliary)
                if response is None and model_call:
                    is_draft = draft_replies is not None and handoff_stage == "draft"
                    with draft_replies.changed if is_draft else nullcontext():
                        if is_draft and draft_replies.retired:
                            raise GenerationStopped("Draft no longer needed after handoff")
                        if is_draft:
                            digest, canonical = draft_request_key(route, payload)
                            entry = draft_replies.register(digest, canonical, auxiliary=auxiliary,
                                                           wire_payload=payload if capture_native_history else None)
                if response is None:
                    response, source, digest = run.execute(route, payload, live, run_id=run_id, branch=branch,
                                                           headers=headers, chunk=chunk, observes_stream=True)
                if entry is not None:
                    draft_replies.complete(entry, response)
                    entry = None
                for frame in terminal_frames:
                    chunk(frame)
                model, usage = usage_of(response)
                if source == "draft-reuse":
                    draft_replies.account_output(usage.get("output_tokens") or 0)
                if model_call:
                    record = {"model_id": model, "usage": usage, "replayed": source == "replay",
                              "source": source, "digest": digest, "duration_s": response.elapsed_s,
                              "tool_schema_sha256": tool_schema_hash(body),
                              "headers_s": response.headers_s, "status": response.status,
                              "first_token_s": response.first_token_s, "cancelled": disconnected}
                    if source in ("replay", "shared"):
                        record.update(recorded_latency_s=response.elapsed_s,
                                      delivery_elapsed_s=monotonic() - started)
                    if reuse is not None:
                        record["draft_match"] = reuse
                        if source == "draft-reuse":
                            record["duration_s"] = monotonic() - started
                    if handoff_stage == "draft":
                        record["draft_auxiliary"] = auxiliary
                    with lock:
                        records.append(record)
                if not sent:
                    if run.stopped.is_set() or response.status == 0:
                        self.send_error(502, "Provider transport stopped or disconnected")
                    else:
                        headers(response.status, response.content_type, response.response_headers)
                        for _, frame in response.chunks:
                            chunk(frame)
            except ReplyInvariantError as error:
                run.fail_reply_audit(error)
                if not sent:
                    self.send_error(502, "Provider reply timing failed its audit")
            except (ReplayMiss, FundingLimit, GenerationStopped) as error:
                if isinstance(error, ReplayMiss):
                    report_miss(error, run_id=run_id, branch=branch)
                if not sent:
                    retired_draft = (isinstance(error, GenerationStopped) and handoff_stage == "draft"
                                     and draft_replies is not None and draft_replies.retired)
                    # A retired draft or immutable tape miss cannot succeed on retry.
                    self.send_error(400 if retired_draft or isinstance(error, ReplayMiss) else 409, str(error))
                with lock:
                    records.append({"source": "skipped", "skipped_before_start": True, "error": str(error),
                                    "tool_schema_sha256": tool_schema_hash(body),
                                    **({"draft_match": reuse, "digest": digest} if reuse is not None else {})})
            finally:
                mark(handoff_trace, "gateway_request_finished", request=trace_id)
                if entry is not None:
                    draft_replies.complete(entry)

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        server.daemon_threads = False
        with socket_listener(server, poll_interval=.02, trace=handoff_trace, close_phase="gateway_close"):
            yield f"http://127.0.0.1:{server.server_port}", records
