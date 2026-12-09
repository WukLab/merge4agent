"""Shared signals for the tool server and client relay."""


class HandoffNotNeeded(ConnectionError):
    """An idle client was released before it began a model turn."""
