"""Send committed mail through an operator-configured SMTP relay."""

from dataclasses import dataclass
from datetime import datetime, timezone
from email.headerregistry import Address
from email.message import EmailMessage
from email.policy import SMTP
from email.utils import format_datetime
import os
import smtplib
import ssl
from urllib.parse import urlsplit

from .effect_journal import EffectNotSent


@dataclass(frozen=True)
class MailEndpoint:
    url: str
    sender: str
    recipient: str
    username: str | None = None
    password_env: str | None = None

    mode = "outbox"

    def __post_init__(self):
        relay = urlsplit(self.url)
        loopback = relay.hostname in ("127.0.0.1", "::1")
        if (not relay.hostname or relay.port == 0 or relay.username or relay.password
                or relay.path or relay.query or relay.fragment
                or relay.scheme not in ("smtps", "smtp+starttls", "smtp")
                or (relay.scheme == "smtp" and not loopback)):
            raise ValueError("Use a TLS SMTP relay or an explicit loopback test relay")
        if bool(self.username) != bool(self.password_env) or (self.username and relay.scheme == "smtp"):
            raise ValueError("SMTP credentials require TLS and a password environment variable")
        for mailbox in (self.sender, self.recipient):
            if not mailbox.isascii() or not Address(addr_spec=mailbox).domain:
                raise ValueError("Expected a single ASCII SMTP mailbox address")

    @property
    def identity(self):
        return [self.mode, "smtp", self.url, self.sender, self.recipient, self.username, self.password_env]

    def message(self, body, key, limit):
        if (not isinstance(body, dict) or body.keys() != {"subject", "text"}
                or not all(isinstance(value, str) for value in body.values())):
            raise ValueError("An SMTP outbox payload requires subject and text strings")
        message = EmailMessage(policy=SMTP)
        message["From"] = Address(addr_spec=self.sender)
        message["To"] = Address(addr_spec=self.recipient)
        message["Subject"] = body["subject"]
        message["Date"] = format_datetime(datetime.now(timezone.utc))
        message_id = f"<{key}@tmerge.invalid>"
        message["Message-ID"] = message_id
        message.set_content(body["text"], cte="quoted-printable")
        data = message.as_bytes()
        if len(data) > limit:
            raise ValueError("Encoded SMTP message exceeds the size limit")
        return message_id, data

    def deliver(self, body, key, *, timeout, limit):
        message_id, data = self.message(body, key, limit)
        relay = urlsplit(self.url)
        security = ssl.create_default_context() if relay.scheme != "smtp" else None
        connection = None
        try:
            try:
                if relay.scheme == "smtps":
                    connection = smtplib.SMTP_SSL(relay.hostname, relay.port or 465, timeout=timeout, context=security)
                else:
                    connection = smtplib.SMTP(relay.hostname, relay.port or (587 if security else 25), timeout=timeout)
                if relay.scheme == "smtp+starttls":
                    connection.starttls(context=security)
                if self.username:
                    connection.login(self.username, os.environ[self.password_env])
            except (OSError, KeyError) as exc:
                raise EffectNotSent("SMTP relay setup failed before sending the message") from exc
            try:
                connection.sendmail(self.sender, [self.recipient], data)
                status = 250
            except smtplib.SMTPRecipientsRefused as exc:
                status, _ = exc.recipients[self.recipient]
            except (smtplib.SMTPSenderRefused, smtplib.SMTPDataError) as exc:
                status = exc.smtp_code
            # A final 250 means the relay accepted responsibility. Loss of the
            # connection before the response is handled by the effect journal.
            if status != 250 and not 400 <= status < 600:
                raise smtplib.SMTPException("Unexpected SMTP reply")
            return {"transport": "smtp", "status": status, "accepted": status == 250, "message_id": message_id}
        finally:
            if connection is not None:
                connection.close()
