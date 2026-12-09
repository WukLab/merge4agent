"""Typed operation descriptors for application-level staging."""

from dataclasses import dataclass
from typing import Callable

from tmerge.gateway import Unsupported


@dataclass(frozen=True)
class Operation:
    rule: str
    index: int
    call: object
    response: object
    reads: tuple = ()
    writes: tuple = ()


@dataclass(frozen=True)
class OperationRule:
    name: str
    tool: str
    footprint: Callable


class RuleRegistry:
    def __init__(self, rules, *, overlaps):
        self.rules = {}
        self.overlaps = overlaps
        for rule in rules:
            if rule.tool in self.rules:
                raise ValueError(f"Multiple rules claim {rule.tool}")
            self.rules[rule.tool] = rule

    @property
    def tools(self):
        return frozenset(self.rules)

    def parse(self, calls, responses):
        ops = []
        for index, (call, response) in enumerate(zip(calls, responses, strict=True)):
            rule = self.rules.get(call.name)
            if rule is None:
                raise Unsupported(f"No operation rule for {call.name}")
            reads, writes = map(tuple, rule.footprint(call, response))
            for previous in ops:
                if previous.rule != rule.name and any(
                    self.overlaps(a, b) for a in previous.writes for b in writes
                ):
                    raise Unsupported("Different rules write overlapping resources within the trace")
            ops.append(Operation(rule.name, index, call, response, reads, writes))
        return tuple(ops)


@dataclass(frozen=True)
class StagedMerge:
    owner: object
    calls: tuple
    method: str | None = None
