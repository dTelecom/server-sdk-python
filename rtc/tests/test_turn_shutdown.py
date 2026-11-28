import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from aioice.turn import TurnClientTcpProtocol, TurnClientUdpProtocol, TurnTransport
from dtelecom_rtc import _turn
from dtelecom_rtc.transport import Session


def turn_fixture(client_type, *, tls):
    client = client_type(("127.0.0.1", 443), "test", "test", 600, 120)
    stream = Mock(spec=asyncio.Transport)
    extras = {
        "ssl_object": object() if tls else None,
        "socket": Mock(fileno=lambda: 42),
    }
    stream.get_extra_info.side_effect = extras.get
    stream.is_closing.return_value = False
    client.transport = stream
    return TurnTransport(client), stream


def peer_with_transports(*transports):
    # BUNDLE can expose the same ICE gatherer through both RTP and SCTP.
    ice = SimpleNamespace(_protocols=[SimpleNamespace(transport=t) for t in transports])
    dtls = Mock(transport=SimpleNamespace(iceGatherer=SimpleNamespace(_connection=ice)))
    endpoint = SimpleNamespace(transport=dtls)
    return SimpleNamespace(
        sctp=endpoint, getReceivers=lambda: [endpoint], close=AsyncMock()
    )


def test_only_owned_turn_tls_streams_are_selected():
    tls, stream = turn_fixture(TurnClientTcpProtocol, tls=True)
    tcp, _ = turn_fixture(TurnClientTcpProtocol, tls=False)
    udp, _ = turn_fixture(TurnClientUdpProtocol, tls=False)
    direct_ice_socket = Mock(spec=asyncio.DatagramTransport)
    peer = peer_with_transports(tls, tcp, udp, direct_ice_socket)
    assert _turn._turn_tls_transports(peer) == {tls: stream}
    # Unknown gatherer internals leave the standard backend close path active.
    del peer.sctp.transport.transport.iceGatherer._connection
    assert _turn._turn_tls_transports(peer) == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("remote_closes", [True, False])
async def test_finish_tls_after_allocation_deletion(monkeypatch, remote_closes):
    monkeypatch.setattr(_turn, "_TLS_CLOSE_GRACE", 0.01)
    relay, stream = turn_fixture(TurnClientTcpProtocol, tls=True)
    peer = peer_with_transports(relay)
    started = asyncio.Event()
    allow_deletion = asyncio.Event()
    socket_closed = asyncio.Event()
    stream.abort.side_effect = socket_closed.set

    async def delete():
        await allow_deletion.wait()
        stream.is_closing.return_value = True
        if remote_closes:
            socket_closed.set()

    async def close():
        relay._TurnTransport__close_task = asyncio.create_task(delete())
        started.set()
        await relay._TurnTransport__close_task
        await socket_closed.wait()

    peer.close.side_effect = close
    task = asyncio.create_task(_turn.close_peer(peer))
    await asyncio.wait_for(started.wait(), 1)
    # Even if the socket starts closing independently, finish TURN deletion.
    stream.is_closing.return_value = True
    await asyncio.sleep(0.035)
    stream.abort.assert_not_called()
    allow_deletion.set()
    await asyncio.wait_for(task, 1)
    if remote_closes:
        stream.abort.assert_not_called()
    else:
        stream.abort.assert_called_once_with()
    peer.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_cancelled_close_waiter_does_not_interrupt_peer_cleanup():
    started, release = asyncio.Event(), asyncio.Event()
    peer = peer_with_transports()

    async def close():
        started.set()
        await release.wait()

    peer.close.side_effect = close
    session = Session(None, timeout=1)
    session.peers = [peer]
    first = asyncio.create_task(session.close())
    await asyncio.wait_for(started.wait(), 1)
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    second = asyncio.create_task(session.close())
    await asyncio.sleep(0)
    assert not second.done()
    release.set()
    await asyncio.wait_for(second, 1)
    await session.close()
    peer.close.assert_awaited_once()
