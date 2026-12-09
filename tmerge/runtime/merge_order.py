"""Order trusted staging rules for complete, recorded tool traces."""

from dataclasses import dataclass
from enum import IntEnum
from typing import Callable, ContextManager


class MergePhase(IntEnum):
    PROCESS_AND_FILES = 0
    PROCESS = 1
    FILE = 2
    OBJECT = 3


@dataclass(frozen=True)
class MergeRule:
    name: str
    phase: MergePhase
    tools: frozenset[str]
    stage: Callable[..., ContextManager]
    base_snapshot: bool = False
    history: bool = False
    aliases: tuple[str, ...] = ()

    def __post_init__(self):
        if not self.name or not self.tools:
            raise ValueError("A staging rule requires a name and the tool names it covers")


class MergeOrder:
    """Routing is advisory. Each stage must certify the entire attempt."""

    reserved = frozenset({"auto", "promotion", "replay"})

    def __init__(self, rules, strategies):
        rules = tuple(rules)
        self.named = {name: (name, stage, False, False) for name, stage in (strategies or {}).items()}
        for rule in rules:
            for name in (rule.name, *rule.aliases):
                if name in self.named:
                    raise ValueError(f"Duplicate merge rule: {name}")
                self.named[name] = (rule.name, rule.stage, rule.base_snapshot, rule.history)
        if self.named.keys() & self.reserved:
            raise ValueError("auto, promotion and replay are reserved policies")
        self.rules = tuple(sorted(rules, key=lambda rule: rule.phase))
        self.keeps_history = any(rule.history for rule in rules)
        self.by_tool = {}
        for index, rule in enumerate(self.rules):
            for tool in rule.tools:
                self.by_tool.setdefault(tool, set()).add(index)

    def knows(self, policy):
        return isinstance(policy, str) and (policy in self.reserved or policy in self.named)

    def needs_base_snapshot(self, policy):
        if policy == "auto":
            return any(rule.base_snapshot for rule in self.rules)
        return policy in self.named and self.named[policy][2]

    def candidates(self, policy, calls):
        if policy == "auto":
            eligible = [self.by_tool.get(tool, set()) for tool in {call.name for call in calls}]
            for index in sorted(set.intersection(*eligible)) if eligible else ():
                rule = self.rules[index]
                yield rule.name, rule.stage, rule.base_snapshot, rule.history
        elif policy in self.named:
            yield self.named[policy]
