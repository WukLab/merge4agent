"""Provider request identity and the assistant history carried by a decision."""

from hashlib import sha256
import json


MESSAGES = "_tmerge_messages"
MESSAGES_VERSION = "2023-06-01"


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def messages_wire(payload):
    body = json.loads(payload)
    headers = body.pop(MESSAGES)
    if (not isinstance(headers, dict) or "anthropic-version" not in headers
            or set(headers) - {"anthropic-version", "anthropic-beta"}
            or any(not isinstance(value, str) or not value or any(ord(c) < 32 or ord(c) > 126 for c in value)
                   for value in headers.values())):
        raise ValueError("Invalid Messages protocol headers")
    if set(body) - {"model", "max_tokens", "system", "messages", "thinking", "output_config", "stream"}:
        raise ValueError("Unsupported field in a Messages request")
    route = "/v1/messages" + "".join(f"\n{name}={headers[name]}" for name in sorted(headers))
    return route, canonical(body), headers


def is_messages(payload):
    return f'"{MESSAGES}"' in payload and MESSAGES in json.loads(payload)


def request_digest(payload):
    if is_messages(payload):
        route, body, _ = messages_wire(payload)
        payload = route + "\0" + body
    return sha256(payload.encode()).hexdigest()


def output_cap_field(request):
    return "max_tokens" if MESSAGES in request else "max_completion_tokens"


class DecisionText(str):
    def __new__(cls, text, assistant_blocks):
        decision = super().__new__(cls, text)
        decision.assistant_blocks = assistant_blocks
        return decision


def decision_text(reply):
    if "assistant_blocks" in reply:
        return DecisionText(reply["content"], reply["assistant_blocks"])
    return reply["content"]


def decision_request(model, messages, schema):
    settings = dict(model)
    transport = settings.pop("transport", "chat")
    if transport == "chat":
        return {**settings, "messages": messages, "response_format": {"type": "json_schema", "json_schema": {
            "name": "sandbox_tool_call", "strict": True, "schema": schema}}}
    if transport != "messages":
        raise ValueError("Unknown decision transport")
    return {
        MESSAGES: {"anthropic-version": MESSAGES_VERSION},
        "model": model["model"],
        "system": messages[0]["content"],
        "messages": messages[1:],
        "max_tokens": model["max_completion_tokens"],
        "thinking": {"type": "adaptive", "display": "summarized"},
        "output_config": {"effort": model["reasoning_effort"],
                          "format": {"type": "json_schema", "schema": schema}},
    }
