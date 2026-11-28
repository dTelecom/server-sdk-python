import asyncio
import json
import struct
from pathlib import Path

import pytest
from dtelecom_server.protocol import message_type
from google.protobuf import descriptor_pool

from dtelecom_rtc import AudioFrame, AudioSource, Room
from dtelecom_rtc.audio import SourceTrack
from dtelecom_rtc.transport import configuration, ranked_urls, signal_url, stream_ids


def test_fork_wire_fixtures_and_namespace():
    rows = json.loads(Path(__file__).with_name("wire.json").read_text())
    decoded = {}
    for name, row in rows.items():
        raw = bytes.fromhex(row["hex"])
        obj = message_type(row["type"]).FromString(raw)
        assert obj.SerializeToString(deterministic=True) == raw
        decoded[name] = obj
    assert decoded["data"].user.HasField("topic")
    assert decoded["data"].user.destination_sids == ["PA_dest"]
    assert decoded["refresh"].WhichOneof("message") == "refresh_token"
    assert decoded["join"].join.room.key == "demo-key"
    assert decoded["request_trickle"].trickle.target == 1
    with pytest.raises(KeyError):
        descriptor_pool.Default().FindFileByName("livekit_rtc.proto")


def test_ranked_urls_are_normalized_and_do_not_downgrade():
    nodes = ranked_urls(
        "https://one.example/",
        [
            "wss://one.example",
            "ws://two.example",
            "broken",
            "wss://three.example/",
            "https://three.example",
        ],
    )
    assert nodes == ("wss://one.example", "wss://three.example")
    assert signal_url(nodes[0], "a&b", True).endswith(
        "auto_subscribe=1&access_token=a%26b"
    )


def test_only_tls_urls_used_when_forced():
    join = message_type("JoinResponse")(
        ice_servers=[
            {
                "urls": ["turn:example.org", "turns:example.org:443?transport=tcp"],
                "username": "test",
                "credential": "fixture",
            }
        ]
    )
    config = configuration(join, True)
    assert config.iceTransportPolicy.value == "relay"
    assert config.iceServers[0].urls == ["turns:example.org:443?transport=tcp"]


def test_remote_track_matching_uses_fork_stream_sids():
    ids = stream_ids("a=msid:PA_other|TR_pub native\r\n")
    assert ids["native"] == ("PA_other", "TR_pub")


@pytest.mark.asyncio
async def test_source_clear_aborts_queued_writes_and_drains():
    source = AudioSource(16000, queue_ms=20)
    frame = AudioFrame(struct.pack("<320h", *([313] * 320)), 16000)
    await source.capture_frame(frame)
    blocked = asyncio.create_task(source.capture_frame(frame))
    await asyncio.sleep(0)
    assert not blocked.done()
    source.clear_queue()
    await blocked
    await source.drain()
    media = SourceTrack(source)
    silence = await media.recv()
    assert bytes(silence.planes[0]) == bytes(640)
    await source.capture_frame(frame)
    next_frame = await media.recv()
    assert bytes(next_frame.planes[0]) == frame.data and next_frame.pts == 320
    source.close()


def test_source_rejects_misaligned_pcm():
    with pytest.raises(ValueError):
        AudioFrame(b"odd", 48000, 2)


def test_metadata_and_data_attribution_from_fork_updates():
    room = Room()
    seen = []
    room.on("data_received", lambda *args: seen.append(args))
    room._joined(
        message_type("JoinResponse")(
            room={"name": "demo"}, participant={"sid": "PA_me"}
        )
    )
    room._participant(
        message_type("ParticipantInfo")(sid="PA_x", identity="peer", metadata="one")
    )
    room._data(
        message_type("DataPacket")(
            kind=1, user={"participant_sid": "PA_x", "payload": b"x", "topic": "t"}
        )
    )
    assert seen[0][0] == b"x" and seen[0][1].identity == "peer"
    assert seen[0][2:] == ("lossy", "t")
    room._participant(
        message_type("ParticipantInfo")(sid="PA_x", identity="peer", state=3)
    )
    assert not room.remote_participants


@pytest.mark.asyncio
@pytest.mark.parametrize("audio_first", [False, True])
async def test_publisher_trickle_reaches_bundle_transport(audio_first):
    from aiortc import RTCBundlePolicy, RTCConfiguration, RTCPeerConnection
    from aiortc.sdp import candidate_from_sdp

    from dtelecom_rtc.transport import Session

    session = Session(Room(), 3)
    pc = RTCPeerConnection(
        RTCConfiguration(iceServers=[], bundlePolicy=RTCBundlePolicy.MAX_BUNDLE)
    )
    session.pub = pc
    try:
        if audio_first:
            audio = pc.addTransceiver("audio", direction="sendonly")
        session.ensure_channels()
        await pc.setLocalDescription(await pc.createOffer())
        mid = next(
            line.split()[1]
            for line in pc.localDescription.sdp.splitlines()
            if line.startswith("a=group:BUNDLE")
        )
        ice = (
            audio.receiver.transport.transport
            if audio_first
            else pc.sctp.transport.transport
        )
        ice_candidate = candidate_from_sdp(
            "test 1 udp 2122260223 192.0.2.1 17000 typ host"
        )
        ice_candidate.sdpMid = mid
        await pc.addIceCandidate(ice_candidate)
        assert len(ice.getRemoteCandidates()) == 1
    finally:
        await pc.close()


def test_pcm_and_data_helpers():
    from dtelecom_rtc import (
        create_text_message,
        decode_data_packet,
        downsample,
        upsample,
    )

    frame = AudioFrame(struct.pack("<6h", 1, 2, 3, 4, 5, 6), 48000)
    assert downsample(frame, 16000).data == struct.pack("<2h", 2, 5)
    assert upsample(downsample(frame, 16000), 48000).data == struct.pack(
        "<6h", 2, 3, 4, 5, 5, 5
    )
    data = decode_data_packet(
        create_text_message("PA", "héllo", destination_sids=["PB"])
    )
    assert data.user.payload.decode() == "héllo" and not data.user.HasField("topic")
    assert data.user.destination_sids == ["PB"]


@pytest.mark.asyncio
async def test_dtx_clock_bridges_stall_only_once():
    from fractions import Fraction

    import av
    from aiortc import MediaStreamTrack

    from dtelecom_rtc import RemoteAudioTrack

    class Frames(MediaStreamTrack):
        kind = "audio"

        def __init__(self):
            super().__init__()
            self.frames = asyncio.Queue()

        async def recv(self):
            return await self.frames.get()

    def samples(pts):
        frame = av.AudioFrame(format="s16", layout="mono", samples=320)
        frame.planes[0].update(struct.pack("<320h", *([413] * 320)))
        frame.pts, frame.sample_rate, frame.time_base = pts, 16000, Fraction(1, 16000)
        return frame

    incoming = Frames()
    track = RemoteAudioTrack(incoming)
    stream = track.stream(16000)
    await incoming.frames.put(samples(0))
    assert (await anext(stream)).data != bytes(640)
    assert (await asyncio.wait_for(anext(stream), 1)).data == bytes(640)
    await incoming.frames.put(samples(960))
    # 640 missing samples in the RTP timestamps, including 320 already sent on the stall timer.
    assert (await anext(stream)).data == bytes(640)
    assert (await anext(stream)).data != bytes(640)
    track.stop()
    with pytest.raises(StopAsyncIteration):
        await anext(stream)


@pytest.mark.asyncio
async def test_terminal_grant_denial_stops_ranked_join(monkeypatch):
    from dtelecom_rtc import SessionEnded
    from dtelecom_rtc.transport import Session

    visits = []

    async def refuse(self, url, *args):
        visits.append(url)
        raise SessionEnded("grant denied")

    monkeypatch.setattr(Session, "open", refuse)
    room = Room()
    with pytest.raises(SessionEnded, match="denied"):
        await room.connect(
            "wss://first.example", "test", fallback_urls=["wss://second.example"]
        )
    assert visits == ["wss://first.example"] and not room.is_connected


@pytest.mark.asyncio
async def test_cancel_initial_join_leaves_room_reusable(monkeypatch):
    from dtelecom_rtc.transport import Session

    entered = asyncio.Event()

    async def wait(self, *args):
        entered.set()
        await asyncio.Future()

    monkeypatch.setattr(Session, "open", wait)
    room = Room()
    connecting = asyncio.create_task(room.connect("wss://example.org", "test"))
    await entered.wait()
    await room.disconnect()
    assert connecting.cancelled() and room.state == "disconnected"


@pytest.mark.asyncio
async def test_issuer_refresh_replaces_candidates_during_join(monkeypatch):
    from dtelecom_rtc.transport import Session, TransportError

    room = Room()
    visits = []

    async def connect(self, url, token, *_):
        visits.append((url, token))
        if len(visits) == 1:
            room.update_connection_token("second", ["wss://new.example"])
            raise TransportError("offline")
        self.room._joined(message_type("JoinResponse")(participant={"sid": "PA"}))

    monkeypatch.setattr(Session, "open", connect)
    await room.connect(
        "wss://first.example", "first", fallback_urls=["wss://old.example"]
    )
    assert visits == [("wss://first.example", "first"), ("wss://new.example", "second")]
    await room.disconnect()


@pytest.mark.asyncio
@pytest.mark.parametrize("in_flight", [False, True])
async def test_unpublish_during_recovery_cancels_republication(in_flight):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from dtelecom_rtc import LocalPublication, Participant
    from dtelecom_rtc.transport import Session

    room = Room()
    room.state = "reconnecting"
    room.local_participant = Participant("PA_test", "agent")
    output = LocalPublication("TR_old", "output", AudioSource(), False)
    room.local_publications.append(output)
    session = Session(room, 3)
    entered, resume = asyncio.Event(), asyncio.Event()
    transceiver = SimpleNamespace(stop=AsyncMock())

    async def publish(*args):
        entered.set()
        await resume.wait()
        return SimpleNamespace(sid="TR_new"), transceiver

    session.publish = publish
    session.negotiate = AsyncMock()
    if in_flight:
        restoring = asyncio.create_task(room._restore_publication(session, output))
        await entered.wait()
        removal = asyncio.create_task(room.unpublish_audio(output))
        await asyncio.sleep(0)
        assert output not in room.local_publications and not removal.done()
        resume.set()
        await asyncio.gather(restoring, removal)
        transceiver.stop.assert_awaited_once()
        session.negotiate.assert_awaited_once()
    else:
        await room.unpublish_audio(output)
        assert not entered.is_set()
    assert output not in room.local_publications
    assert not room.local_participant.publications


@pytest.mark.asyncio
async def test_reconnecting_precedes_transport_and_peer_teardown(monkeypatch):
    from dtelecom_rtc import Participant, SessionEnded, TransportError
    from dtelecom_rtc.transport import Session

    room = Room()
    room.state = "connected"
    old = Session(room, 1)
    room._session = old
    room.remote_participants["PA"] = Participant("PA", "remote")
    records = []
    room.on("reconnecting", lambda: records.append(("reconnecting", room.state)))
    room.on(
        "participant_disconnected", lambda p: records.append(("peer_left", room.state))
    )

    async def close():
        records.append(("close", room.state))

    async def terminal():
        raise SessionEnded("finished")

    monkeypatch.setattr(old, "close", close)
    monkeypatch.setattr(room, "_join", terminal)
    old.fail(TransportError("offline"))
    await room._watch()
    assert records == [
        ("reconnecting", "reconnecting"),
        ("close", "reconnecting"),
        ("peer_left", "reconnecting"),
    ]
    assert room.state == "disconnected"
