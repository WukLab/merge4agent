"""In-memory reservations for a single run's optional spend limit."""

from decimal import Decimal, ROUND_UP
import json
from threading import Lock


class FundingLimit(RuntimeError):
    """A request cannot be sent within the run's spend limit."""


def units(dollars):
    return int((Decimal(str(dollars)) * Decimal(10**9)).to_integral_value(rounding=ROUND_UP))


class SpendLimit:
    def __init__(self, cap):
        if not Decimal(str(cap)).is_finite() or cap <= 0:
            raise ValueError("The spend limit must be finite and positive")
        self.cap = units(cap)
        self.spent = 0
        self.outstanding = 0
        self.breached = False
        self.lock = Lock()

    def reserve(self, dollars):
        amount = units(dollars)
        with self.lock:
            if self.breached or self.spent + self.outstanding + amount > self.cap:
                raise FundingLimit("This request would exceed --max-usd")
            self.outstanding += amount
        return amount

    def settle(self, reserved, dollars):
        # Keep a reservation when the provider may have billed without reporting usage.
        if dollars is None:
            return
        billed = units(dollars)
        with self.lock:
            self.outstanding -= reserved
            self.spent += billed
            self.breached |= billed > reserved

    def status(self):
        with self.lock:
            return {"spend_usd": self.spent / 10**9, "unsettled_reservations_usd": self.outstanding / 10**9,
                    "cap_usd": self.cap / 10**9, "budget_transport_breached": self.breached}


def request_reservation(payload, rates, *, cache_write_rates=None):
    request = json.loads(payload)
    messages = request["messages"]
    if any(not isinstance(message.get("content"), str) for message in messages):
        raise FundingLimit("This budget gateway supports text-only requests with enforceable token bounds")
    model = request["model"]
    if model not in rates:
        raise FundingLimit(f"No approved rate for {model}")
    count = request.get("max_completion_tokens")
    if type(count) is not int or count < 1:
        raise FundingLimit("A paid request requires a positive provider output cap")
    # Byte length bounds text tokenization. Budget extra for provider chat
    # framing and structured-output schema tokens, even on a prefixed prompt.
    prompt = len(payload.encode() if isinstance(payload, str) else payload) + 32 * len(messages) + 512
    input_rate, _, output_rate = rates[model]
    if write_rate := (cache_write_rates or {}).get(model):
        options = request.get("prompt_cache_options") or {}
        if options.get("ttl", "30m") != "30m" or request.get("prompt_cache_retention") not in (None, "in_memory"):
            raise FundingLimit("The Chat reservation covers only the standard 30-minute cache")
        input_rate = max(input_rate, write_rate)
    multiplier_in, multiplier_out = (2, 1.5) if prompt > 272_000 else (1, 1)
    return (prompt * input_rate * multiplier_in + count * output_rate * multiplier_out) / 10**6
