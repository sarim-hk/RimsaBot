from __future__ import annotations
import logging
import socket

log = logging.getLogger(__name__)

# Linux defaults SO_RCVBUF to ~212 KiB, which a burst of video fragments (a
# join-triggered keyframe, or an event-loop stall) can overflow. Dropped UDP
# datagrams are invisible to the application except as missing fragments.
UDP_BUFFER_BYTES = 2 * 1024 * 1024

def widen_udp_socket(transport, size: int = UDP_BUFFER_BYTES) -> None:
    """Ask the kernel for larger UDP send/receive buffers on a voice socket."""
    try:
        sock = transport.get_extra_info("socket")
    except (AttributeError, RuntimeError):
        sock = None
    if sock is None:
        return
    for option in (socket.SO_RCVBUF, socket.SO_SNDBUF):
        try:
            sock.setsockopt(socket.SOL_SOCKET, option, size)
        except (OSError, AttributeError) as e:
            log.debug("could not resize UDP buffer: %s", e)
