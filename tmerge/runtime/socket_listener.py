"""Serve a tool or provider socket and drain it on shutdown."""

from contextlib import contextmanager
from threading import Thread


@contextmanager
def socket_listener(server, *, poll_interval=.5, trace=None, close_phase=None):
    worker = Thread(target=server.serve_forever, kwargs={"poll_interval": poll_interval})
    worker.start()
    try:
        yield
    finally:
        server.shutdown()
        worker.join()
