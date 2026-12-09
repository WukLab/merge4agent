from contextlib import ExitStack
from socket import create_connection
from socketserver import StreamRequestHandler, TCPServer
from threading import Event, Thread
from unittest import TestCase

from .socket_listener import socket_listener


class SocketListenerTests(TestCase):
    def test_shutdown_waits_for_an_accepted_request(self):
        entered, release, stopping, stopped = (Event() for _ in range(4))

        class Handler(StreamRequestHandler):
            def handle(self):
                entered.set()
                self.wfile.write(self.rfile.readline())
                if not release.wait(3):
                    raise TimeoutError("The test did not release the tool")

        with TCPServer(("127.0.0.1", 0), Handler) as server:
            with ExitStack() as scope:
                scope.enter_context(socket_listener(server))
                worker = None

                def stop():
                    stopping.set()
                    scope.close()
                    stopped.set()

                try:
                    with create_connection(server.server_address, timeout=3) as conn, conn.makefile("rb") as replies:
                        conn.sendall(b"accepted tool\n")
                        self.assertTrue(entered.wait(3))
                        self.assertEqual(replies.readline(), b"accepted tool\n")
                        worker = Thread(target=stop)
                        worker.start()
                        self.assertTrue(stopping.wait(3))
                        self.assertFalse(stopped.wait(.05))
                finally:
                    release.set()
                    if worker is not None:
                        worker.join(3)
                self.assertTrue(stopped.is_set())
