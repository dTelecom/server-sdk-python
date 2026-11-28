"""Finish peer cleanup when a TURN/TLS server leaves its accepted stream open."""

import asyncio

from aioice.turn import TurnClientTcpProtocol, TurnTransport
from aiortc import RTCPeerConnection

_TLS_CLOSE_GRACE = 1.0


def _turn_tls_transports(
    peer: RTCPeerConnection,
) -> dict[TurnTransport, asyncio.Transport]:
    dtls_transports = {receiver.transport for receiver in peer.getReceivers()}
    if peer.sctp is not None:
        dtls_transports.add(peer.sctp.transport)

    relays = {}
    for dtls in dtls_transports:
        # aiortc and aioice expose ICE candidates but no public access to their
        # sockets. Keep private discovery local to the pinned relay implementation.
        ice = getattr(dtls.transport.iceGatherer, "_connection", None)
        for protocol in getattr(ice, "_protocols", ()):
            turn = getattr(protocol, "transport", None)
            if not isinstance(turn, TurnTransport):
                continue
            client = getattr(turn, "_TurnTransport__inner_protocol", None)
            if isinstance(client, TurnClientTcpProtocol):
                stream = client.transport
                if stream.get_extra_info("ssl_object") is not None:
                    relays[turn] = stream
    return relays


async def close_peer(peer: RTCPeerConnection) -> None:
    relays = _turn_tls_transports(peer)
    if not relays:
        await peer.close()
        return

    closing = asyncio.create_task(peer.close())
    observed = set()
    try:
        while relays:
            done, _ = await asyncio.wait((closing,), timeout=_TLS_CLOSE_GRACE)
            if done:
                break
            for turn, stream in list(relays.items()):
                deletion = getattr(turn, "_TurnTransport__close_task", None)
                if deletion is None or not deletion.done() or not stream.is_closing():
                    continue
                # The TURN deletion has finished and the TLS stream is closing.
                # Allow one full grace interval for the server's close_notify.
                if turn in observed:
                    sock = stream.get_extra_info("socket")
                    if sock is not None and sock.fileno() >= 0:
                        stream.abort()
                    del relays[turn]
                else:
                    observed.add(turn)
    finally:
        await closing
