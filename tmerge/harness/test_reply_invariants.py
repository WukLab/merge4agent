from threading import Event
from unittest import TestCase
from unittest.mock import patch

from tmerge.harness.recordings import Body
from tmerge.harness.reply_cache import LiveReply
from tmerge.harness.reply_gateway import ReplyInvariantError, deliver, deliver_shared


class ReplyAuditTests(TestCase):

    def test_gateway_refuses_early_delivery_even_when_wait_returns(self):
        body = Body(200, "application/json", .1, ((.2, b"reply"),), .3)
        with patch("tmerge.harness.reply_gateway.monotonic", return_value=5), patch.object(Event, "wait", return_value=False):
            with self.assertRaisesRegex(ReplyInvariantError, "recorded deadline"):
                deliver(body, 5, chunk=lambda _: self.fail("Delivered too early"))

    def test_gateway_paces_stream_events_and_holds_completion_until_total_latency(self):
        data = b'data: {"type":"response.output_text.delta","delta":"x"}\n\n'
        done = b'data: [DONE]\n\n'
        body = Body(200, "text/event-stream", .1, ((.2, data), (.3, done)), .5)
        stream = LiveReply()
        stream.publish(.1, "headers", (body.status, body.content_type, ()))
        for offset, frame in body.chunks:
            stream.publish(offset, "chunk", (frame,))
        stream.finish(body)
        for shared in (False, True):
            with self.subTest(shared=shared):
                delivered, offset = [], 0

                def pace(started, offered, stop):
                    nonlocal offset
                    offset = max(offset, offered)

                def headers(*_):
                    delivered.append((offset, "headers"))

                def chunk(frame):
                    delivered.append((offset, frame))

                with patch("tmerge.harness.reply_gateway.wait_for_delivery", side_effect=pace):
                    if shared:
                        deliver_shared(stream, 0, headers=headers, chunk=chunk, stop=None)
                    else:
                        deliver(body, 0, headers=headers, chunk=chunk)
                self.assertEqual(delivered, [(.1, "headers"), (.2, data), (.5, done)])
