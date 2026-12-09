"""Compatibility contexts for operations that can wait or overlap."""
from contextlib import nullcontext


def current():
    return None


def current_lane():
    return None


def phase(*_):
    return nullcontext()


def wait_for(*_):
    return nullcontext()


def span(*_, **__):
    return nullcontext()


def timed(*_):
    return lambda target: target


def mark(*_, **__):
    pass


def spawn_timing(*_, **__):
    return nullcontext()


def on_lane(_trace, _name, target, *args, **kwargs):
    return target(*args, **kwargs)


def record(*_, **__):
    pass
