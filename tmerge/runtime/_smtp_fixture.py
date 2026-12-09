"""A loopback SMTP fixture for the broker and TClone integration tests."""

from contextlib import contextmanager
from email import policy
from email.parser import BytesParser
from socketserver import StreamRequestHandler, ThreadingTCPServer
from threading import Thread


class MailRelay(StreamRequestHandler):
    def handle(self):
        self.reply(b"220 tmerge test relay")
        envelope = {}
        while raw := self.rfile.readline():
            command, _, value = raw.rstrip(b"\r\n").partition(b" ")
            command = command.upper()
            if command in (b"EHLO", b"HELO", b"RSET"):
                self.reply(b"250 ready")
            elif command in (b"MAIL", b"RCPT"):
                envelope[command] = value
                self.reply(b"250 envelope accepted")
            elif command == b"DATA":
                self.reply(b"354 send message")
                data = bytearray()
                while line := self.rfile.readline():
                    if line == b".\r\n":
                        break
                    data.extend(line[1:] if line.startswith(b"..") else line)
                if not line:
                    return
                self.server.messages.append((envelope.copy(), BytesParser(policy=policy.default).parsebytes(data)))
                if self.server.data_reply is None:
                    return
                self.reply(self.server.data_reply)
            elif command == b"QUIT":
                self.reply(b"221 done")
                return
            else:
                self.reply(b"500 unexpected test command")

    def reply(self, text):
        self.wfile.write(text + b"\r\n")


@contextmanager
def mail_service(data_reply=b"250 accepted"):
    with ThreadingTCPServer(("127.0.0.1", 0), MailRelay) as server:
        server.messages = []
        server.data_reply = data_reply
        worker = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
        worker.start()
        try:
            yield server
        finally:
            server.shutdown()
            worker.join()
