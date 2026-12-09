"""Status codes and errors shared by tool and workspace authorities."""

from enum import Enum

class Status(str, Enum):
    COMMITTED = "committed"
    CONFLICT = "conflict"
    UNSUPPORTED = "unsupported"
    INDETERMINATE = "indeterminate"
    EXPIRED = "expired"
    SUPERSEDED = "superseded"
    WAITING = "waiting"
    BLOCKED = "blocked"


class AuthorityBlocked(RuntimeError):
    """A prior publication may still change the authoritative state."""


class PublicationIndeterminate(AuthorityBlocked):
    """A durable publication may have committed and requires recovery."""


class Unsupported(ValueError):
    """The adapter cannot faithfully extract this operation."""
