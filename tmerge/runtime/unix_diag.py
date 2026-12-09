"""Read UNIX socket links from the Linux network namespace of this process."""

import json
import socket
from struct import Struct


NETLINK_SOCK_DIAG = 4
SOCK_DIAG_BY_FAMILY = 20
NLMSG_ERROR = 2
NLMSG_DONE = 3
NLM_F_REQUEST_DUMP = 0x301
NLM_F_DUMP_INTR = 0x10
UDIAG_SHOW_PEER_AND_ICONS = 0x0C
UNIX_DIAG_PEER = 2
UNIX_DIAG_ICONS = 3

HEADER = Struct("=IHHII")
REQUEST = Struct("=BBHIIIII")
SOCKET = Struct("=BBBBIII")
ATTRIBUTE = Struct("=HH")
INODE = Struct("=I")
STATUS = Struct("=i")


def align(length):
    return (length + 3) & ~3


def decode_socket(payload):
    if len(payload) < SOCKET.size:
        raise RuntimeError("Truncated UNIX socket diagnostic")
    family, _, _, _, inode, _, _ = SOCKET.unpack_from(payload)
    if family != socket.AF_UNIX:
        raise RuntimeError("Unexpected socket family in UNIX diagnostics")
    linked = []
    payload = payload[align(SOCKET.size):]
    while payload:
        if len(payload) < ATTRIBUTE.size:
            raise RuntimeError("Truncated UNIX socket attribute")
        length, kind = ATTRIBUTE.unpack_from(payload)
        if not ATTRIBUTE.size <= length <= len(payload):
            raise RuntimeError("Invalid UNIX socket attribute length")
        data = payload[ATTRIBUTE.size:length]
        if kind == UNIX_DIAG_PEER and len(data) != INODE.size:
            raise RuntimeError("Invalid UNIX socket peer")
        if kind in (UNIX_DIAG_PEER, UNIX_DIAG_ICONS):
            if len(data) % INODE.size:
                raise RuntimeError("Invalid UNIX socket inode list")
            linked.extend(value for (value,) in INODE.iter_unpack(data))
        payload = payload[align(length):]
    return inode, linked


def socket_links():
    sequence = 1
    request = REQUEST.pack(socket.AF_UNIX, 0, 0, 0xFFFFFFFF, 0, UDIAG_SHOW_PEER_AND_ICONS, 0, 0)
    header = HEADER.pack(HEADER.size + len(request), SOCK_DIAG_BY_FAMILY, NLM_F_REQUEST_DUMP, sequence, 0)
    links = {}
    with socket.socket(socket.AF_NETLINK, socket.SOCK_RAW, NETLINK_SOCK_DIAG) as sock:
        sock.settimeout(5)
        sock.sendto(header + request, (0, 0))
        while True:
            packet, _, flags, sender = sock.recvmsg(1024 * 1024)
            if not packet or flags & socket.MSG_TRUNC or sender != (0, 0):
                raise RuntimeError("Incomplete or untrusted UNIX socket diagnostics")
            while packet:
                if len(packet) < HEADER.size:
                    raise RuntimeError("Truncated netlink header")
                length, kind, flags, reply, _ = HEADER.unpack_from(packet)
                if (not HEADER.size <= length <= len(packet) or reply != sequence
                        or flags & NLM_F_DUMP_INTR):
                    raise RuntimeError("Invalid or interrupted UNIX socket diagnostics")
                payload = packet[HEADER.size:length]
                if kind in (NLMSG_DONE, NLMSG_ERROR):
                    if payload and (len(payload) < STATUS.size or STATUS.unpack_from(payload)[0]):
                        raise RuntimeError("The kernel could not enumerate UNIX sockets")
                    if kind == NLMSG_DONE:
                        return links
                elif kind == SOCK_DIAG_BY_FAMILY:
                    inode, linked = decode_socket(payload)
                    if inode:
                        links[inode] = linked
                else:
                    raise RuntimeError("Unexpected UNIX diagnostic response")
                packet = packet[align(length):]


if __name__ == "__main__":
    print(json.dumps(socket_links()))
