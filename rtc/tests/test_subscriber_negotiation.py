import asyncio

import pytest
from aiortc import (
    AudioStreamTrack,
    RTCBundlePolicy,
    RTCConfiguration,
    RTCPeerConnection,
    RTCSessionDescription,
)
from aiortc.rtcdtlstransport import RTCDtlsTransport
from dtelecom_rtc import Room
from dtelecom_rtc.transport import Response, Session


@pytest.mark.asyncio
async def test_early_audio_offer_starts_receiver_on_existing_dtls_transport(
    monkeypatch,
):
    # The SFU first offers the subscriber data channel. If somebody is already
    # speaking, its next offer can arrive during that channel's DTLS handshake.
    config = RTCConfiguration(iceServers=[], bundlePolicy=RTCBundlePolicy.MAX_BUNDLE)
    publisher = RTCPeerConnection(config)
    subscriber = RTCPeerConnection(config)
    session = Session(Room(), timeout=5)
    session.sub = subscriber
    session.peers = [RTCPeerConnection(config), subscriber]
    answers = asyncio.Queue()
    handshake_started = asyncio.Event()
    resume_handshake = asyncio.Event()
    handshake = RTCDtlsTransport._do_handshake

    async def pause_subscriber_handshake(transport):
        if subscriber.sctp and transport is subscriber.sctp.transport:
            handshake_started.set()
            await resume_handshake.wait()
        await handshake(transport)

    monkeypatch.setattr(RTCDtlsTransport, "_do_handshake", pause_subscriber_handshake)

    async def send(answer):
        await answers.put(RTCSessionDescription(**answer))

    session.send = send

    @subscriber.on("connectionstatechange")
    def connected():
        if subscriber.connectionState == "connected":
            session.subscriber_connected.set()

    async def offer():
        await publisher.setLocalDescription(await publisher.createOffer())
        desc = publisher.localDescription
        await session.handle(Response(offer={"type": desc.type, "sdp": desc.sdp}))

    try:
        async with asyncio.timeout(5):
            publisher.createDataChannel("_reliable")
            await offer()
            await publisher.setRemoteDescription(await answers.get())
            await handshake_started.wait()
            publisher.addTransceiver(AudioStreamTrack(), direction="sendonly")
            await offer()
            assert answers.empty()
            resume_handshake.set()
            await publisher.setRemoteDescription(await answers.get())
            frame = await subscriber.getReceivers()[0].track.recv()
            assert frame.samples > 0
    finally:
        resume_handshake.set()
        await asyncio.gather(session.close(), publisher.close())


@pytest.mark.asyncio
@pytest.mark.parametrize("close_before_connected", [False, True])
async def test_subscriber_trickle_while_early_offer_waits(close_before_connected):
    import json
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    session = Session(Room(), timeout=5)
    original = RTCSessionDescription(
        "m=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\na=mid:0\r\n", "offer"
    )

    class StubDTLS:
        transport = SimpleNamespace(iceGatherer=SimpleNamespace())

    peer = SimpleNamespace(
        localDescription=original,
        remoteDescription=original,
        sctp=SimpleNamespace(transport=StubDTLS()),
        getReceivers=lambda: [],
        addIceCandidate=AsyncMock(),
        close=AsyncMock(),
    )
    session.sub = peer
    session.peers = [peer, peer]
    calls = []

    async def answer(offer):
        calls.append(("offer", offer.sdp))

    async def add(candidate):
        calls.append(("ice", candidate.sdpMid if candidate else None))

    session._answer_subscriber = answer
    peer.addIceCandidate.side_effect = add

    def trickle(mid):
        init = (
            {
                "candidate": "candidate:test 1 udp 2122260223 192.0.2.1 17000 typ host",
                "sdpMid": mid,
            }
            if mid is not None
            else {}
        )
        return Response(trickle={"target": 1, "candidateInit": json.dumps(init)})

    await session.handle(Response(offer={"type": "offer", "sdp": "with-microphone"}))
    await session.handle(trickle("1"))
    await session.handle(trickle("0"))
    await session.handle(trickle(None))
    assert calls == [("ice", "0")]

    pending = session._subscriber_negotiation
    if close_before_connected:
        await session.close()
        assert pending.done()
        assert calls == [("ice", "0")]
    else:
        session.subscriber_connected.set()
        await pending
        assert calls == [
            ("ice", "0"),
            ("offer", "with-microphone"),
            ("ice", "1"),
            ("ice", None),
        ]
        await session.close()
