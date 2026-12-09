"""Exercise the socket audit without relying on a host process namespace."""

from pathlib import Path
import socket
from struct import pack
from tempfile import TemporaryDirectory
import unittest

from .socket_inventory import validate_sockets
from .unix_diag import decode_socket


class SocketInventoryTest(unittest.TestCase):
    def setUp(self):
        folder = self.enterContext(TemporaryDirectory())
        self.proc = Path(folder)
        self.net = self.proc / "self" / "net"
        self.net.mkdir(parents=True)
        thread = self.proc / "47" / "task" / "47"
        thread.mkdir(parents=True)
        for owner in (thread, self.proc / "self"):
            (owner / "ns").mkdir()
            (owner / "ns" / "net").symlink_to("net:[17]")
        self.fds = thread / "fd"
        self.fds.mkdir()
        (self.fds / "3").symlink_to("socket:[121]")
        self.unix = {121: []}

    def validate(self):
        validate_sockets(self.proc, anchor="self", unix_links=lambda: self.unix)

    def test_allows_known_unix_and_loopback_socket_descriptors(self):
        (self.fds / "4").symlink_to("socket:[125]")
        (self.net / "tcp").write_text("header\n1: 0100007F:1234 00000000:0000 0A 0 0 0 0 0 125\n")
        self.validate()

    def test_requires_both_ends_of_a_loopback_tcp_connection_inside(self):
        (self.fds / "4").symlink_to("socket:[125]")
        (self.net / "tcp").write_text("header\n1: 0100007F:1234 0100007F:0123 01 0 0 0 0 0 125\n"
                                     "2: 0100007F:0123 0100007F:1234 01 0 0 0 0 0 126\n")
        with self.assertRaisesRegex(PermissionError, "TCP socket peer is outside"):
            self.validate()
        (self.fds / "5").symlink_to("socket:[126]")
        self.validate()

    def test_pairs_an_ipv4_client_with_a_dual_stack_server(self):
        (self.fds / "4").symlink_to("socket:[125]")
        (self.fds / "5").symlink_to("socket:[126]")
        (self.net / "tcp").write_text("header\n1: 0100007F:1234 0100007F:0123 01 0 0 0 0 0 125\n")
        address = "0000000000000000FFFF00000100007F"
        (self.net / "tcp6").write_text(f"header\n2: {address}:0123 {address}:1234 01 0 0 0 0 0 126\n")
        self.validate()

    def test_rejects_a_visible_unix_socket_with_an_external_peer(self):
        self.unix[121] = [122]
        with self.assertRaisesRegex(PermissionError, "peer is outside"):
            self.validate()
        self.unix[122] = [121]
        with self.assertRaisesRegex(PermissionError, "peer is outside"):
            self.validate()
        (self.fds / "4").symlink_to("socket:[122]")
        self.validate()

    def test_reads_connected_peers_and_pending_connections_from_kernel_attributes(self):
        record = pack("=BBBBIII", socket.AF_UNIX, socket.SOCK_STREAM, 1, 0, 121, 0, 0)
        peer = pack("=HHI", 8, 2, 122)
        pending = pack("=HHII", 12, 3, 123, 124)
        self.assertEqual(decode_socket(record + peer + pending), (121, [122, 123, 124]))
        with self.assertRaisesRegex(RuntimeError, "attribute length"):
            decode_socket(record + peer[:-1])

    def test_missing_namespace_is_only_tolerated_for_an_exited_task(self):
        thread = self.proc / "47" / "task" / "48"
        thread.mkdir()
        (thread / "stat").write_text("48 (dead (task)) Z 47")
        self.validate()
        (thread / "stat").write_text("48 (live task) S 47")
        with self.assertRaises(FileNotFoundError):
            self.validate()

    def test_rejects_socket_absent_from_the_namespace(self):
        (self.fds / "4").symlink_to("socket:[900]")
        with self.assertRaisesRegex(PermissionError, "outside the audited"):
            self.validate()

    def test_rejects_non_loopback_remote_address(self):
        (self.fds / "4").symlink_to("socket:[125]")
        (self.net / "tcp").write_text("header\n1: 0100007F:1234 010200C0:0123 01 0 0 0 0 0 125\n")
        with self.assertRaises(PermissionError):
            self.validate()

    def test_includes_a_process_even_without_a_link_from_the_container_init(self):
        thread = self.proc / "72" / "task" / "72"
        (thread / "ns").mkdir(parents=True)
        (thread / "ns" / "net").symlink_to("net:[17]")
        (thread / "fd").mkdir()
        (thread / "fd" / "5").symlink_to("socket:[785]")
        with self.assertRaisesRegex(PermissionError, "outside the audited"):
            self.validate()

    def test_a_new_thread_sharing_existing_descriptors_does_not_change_ownership(self):
        def start_thread():
            thread = self.proc / "47" / "task" / "48"
            (thread / "ns").mkdir(parents=True)
            (thread / "ns" / "net").symlink_to("net:[17]")
            (thread / "fd").mkdir()
            for descriptor in self.fds.iterdir():
                (thread / "fd" / descriptor.name).symlink_to(descriptor.readlink())
            return self.unix

        validate_sockets(self.proc, anchor="self", unix_links=start_thread)

    def test_rejects_socket_ownership_changed_during_audit(self):
        def change_ownership():
            (self.fds / "5").symlink_to("socket:[122]")
            return self.unix

        with self.assertRaisesRegex(PermissionError, "ownership changed"):
            validate_sockets(self.proc, anchor="self", unix_links=change_ownership)
