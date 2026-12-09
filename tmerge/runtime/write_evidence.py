"""Private replay evidence. Model-visible tool replies travel separately."""

from dataclasses import dataclass
from hashlib import sha256
from uuid import uuid4
from xml.etree.ElementTree import fromstring

from tmerge.runtime.replay import response_json


class EffectMismatch(RuntimeError):
    pass


@dataclass(frozen=True)
class WriteEvidence:
    digest: str | None = None
    head_only: bool = False


@dataclass(frozen=True)
class DeferredAfterImage:
    """Certified dirty rows with a version stamp independent of their comparison."""

    rows: tuple
    digest: str
    head_only: bool = False

    @classmethod
    def capture(cls, rows):
        # A distinct stamp is conservative in the version vector. Actual
        # equality is established by comparing effects at transfer time.
        return cls(tuple(rows), uuid4().hex)

    def materialize(self):
        return after_image(repr(self.rows))


@dataclass(frozen=True)
class CheckedReply:
    value: object
    effect: WriteEvidence | DeferredAfterImage | None


UNKNOWN = WriteEvidence()
HEAD_STATE = WriteEvidence(head_only=True)


def after_image(value):
    return WriteEvidence(sha256(response_json(value).encode()).hexdigest())


def unpack(reply):
    if isinstance(reply, CheckedReply):
        return reply.value, reply.effect
    return reply, None


def transferable(effect):
    return effect is None or (effect.digest is not None and not effect.head_only)


def checked_footprint(footprint, effect):
    if effect is not None and (not transferable(effect) or footprint is not None and not footprint.writes):
        return None
    return footprint


def validate_effect(expected, actual, *, tool):
    if isinstance(expected, DeferredAfterImage):
        expected = expected.materialize()
    if isinstance(actual, DeferredAfterImage):
        actual = actual.materialize()
    if expected is None and actual is None:
        return
    if expected != actual or expected is None or not (expected.digest or expected.head_only):
        raise EffectMismatch(f"Unverified write effects for {tool}")


def changed_objects(before, after):
    return [[key, key in after, after.get(key)] for key in sorted(before.keys() | after.keys())
            if key not in before or key not in after or before[key] != after[key]]


def artifact_state(tree):
    """Address native document XML fields separately from opaque package entries."""
    result = {}

    def visit(element, path, member):
        result[member, *path] = (str(element.tag), element.attrib, element.text, element.tail)
        for index, child in enumerate(element):
            visit(child, (*path, index), member)

    for name, file in sorted(tree.items()):
        if name == "document.fodt" or name.endswith((".xml", ".rels")):
            visit(fromstring(file.data), (), name)
        else:
            result[name,] = (file.mode, sha256(file.data).hexdigest())
    return result
