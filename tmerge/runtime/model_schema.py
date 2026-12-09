"""Fingerprint the model-visible tool and structured-output contract."""

from hashlib import sha256
import json


def tool_schema_hash(request):
    if not isinstance(request, dict):
        try:
            request = json.loads(request)
        except (TypeError, ValueError):
            return None
    if not isinstance(request, dict):
        return None
    contract = {
        key: request[key]
        for key in ("tools", "tool_choice", "parallel_tool_calls", "functions", "function_call", "response_format")
        if key in request
    }
    for key in ("text", "output_config"):
        options = request.get(key)
        if isinstance(options, dict) and "format" in options:
            contract[key] = {"format": options["format"]}
    # Keep order inside schemas, including property order and tool enums.
    encoded = json.dumps(contract, ensure_ascii=False, separators=(",", ":"))
    return sha256(encoded.encode()).hexdigest()


def tool_schema_summary(requests):
    hashes = [request.get("tool_schema_sha256") for request in requests]
    distinct = sorted({digest for digest in hashes if digest is not None})
    covered = sum(digest is not None for digest in hashes)
    arm_hash = sha256("\n".join(distinct).encode()).hexdigest() if covered and covered == len(hashes) else None
    return {"tool_schema_sha256": arm_hash, "tool_schema_count": len(distinct), "tool_schema_requests": covered}
