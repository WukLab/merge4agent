"""Check default-deny SMTP policy and durable send outcomes."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from tmerge.gateway import AuthorityBlocked

from ._smtp_fixture import mail_service
from .effect_broker import EffectBroker
from .effect_journal import EffectJournal
from .smtp_outbox import MailEndpoint


SENDER = "sender@example.invalid"
RECIPIENT = "recipient@example.invalid"
BODY = {"subject": "Result", "text": "Fork published. Grüße!"}


class SMTPOutboxTest(unittest.TestCase):
    def setUp(self):
        directory = Path(self.enterContext(TemporaryDirectory()))
        self.journal = EffectJournal(directory / "effects.sqlite")
        self.origin = self.journal.initialize("app", "base")

    def staged(self, relay):
        endpoint = MailEndpoint(f"smtp://127.0.0.1:{relay.server_address[1]}", SENDER, RECIPIENT)
        broker = EffectBroker({"notify": endpoint})
        intent = broker.intent("outbox", "notify", BODY)
        self.assertEqual(relay.messages, [])
        self.journal.publish("app", "winner", self.origin, "published", (intent,))
        return broker

    def test_committed_mail_uses_the_receipt_key_and_is_sent_once(self):
        with mail_service() as relay:
            broker = self.staged(relay)
            broker.drain(self.journal, "app")
            broker.drain(self.journal, "app")
            self.assertEqual(len(relay.messages), 1)
            envelope, message = relay.messages[0]
            receipt, = self.journal.receipts("app", "winner")
            self.assertEqual(receipt["state"], "delivered")
            self.assertTrue(receipt["receipt"]["accepted"])
            self.assertEqual(message["Message-ID"], f"<{receipt['key']}@tmerge.invalid>")
            self.assertEqual(message["To"].addresses[0].addr_spec, RECIPIENT)
            command, address = envelope[b"RCPT"].split(b":", 1)
            self.assertEqual((command.lower(), address), (b"to", f"<{RECIPIENT}>".encode()))
            self.assertEqual(message.get_content().strip(), BODY["text"])

    def test_lost_final_reply_fences_the_authority_without_resend(self):
        with mail_service(None) as relay:
            broker = self.staged(relay)
            for _ in range(2):
                with self.assertRaises(AuthorityBlocked):
                    broker.drain(self.journal, "app")
            self.assertEqual(len(relay.messages), 1)
            self.assertEqual(self.journal.receipts("app", "winner")[0]["state"], "indeterminate")

    def test_an_explicit_data_refusal_is_known(self):
        with mail_service(b"550 rejected") as relay:
            self.staged(relay).drain(self.journal, "app")
            receipt, = self.journal.receipts("app", "winner")
            self.assertEqual(receipt["state"], "refused")
            self.assertFalse(receipt["receipt"]["accepted"])
            self.assertEqual(receipt["receipt"]["status"], 550)

    def test_transient_smtp_reply_is_a_visible_known_deferral(self):
        with mail_service(b"451 try again later") as relay:
            broker = self.staged(relay)
            broker.drain(self.journal, "app")
            broker.drain(self.journal, "app")
            receipt, = self.journal.receipts("app", "winner")
            self.assertEqual((receipt["state"], receipt["receipt"]["status"]), ("deferred", 451))
            self.assertEqual(len(relay.messages), 1)

    def test_mail_policy_rejects_insecure_relays_and_untrusted_recipient_overrides(self):
        with self.assertRaises(ValueError):
            MailEndpoint("smtp://example.invalid", SENDER, RECIPIENT)
        endpoint = MailEndpoint("smtps://example.invalid", SENDER, RECIPIENT)
        broker = EffectBroker({"notify": endpoint})
        with self.assertRaises(PermissionError):
            broker.intent("barrier", "notify", BODY)
        with self.assertRaises(ValueError):
            broker.intent("outbox", "notify", {**BODY, "recipient": "unregistered@example.invalid"})
        with self.assertRaises(ValueError):
            broker.intent("outbox", "notify", {**BODY, "subject": "Injected\nBCC: other@example.invalid"})
