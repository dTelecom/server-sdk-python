import base64
import hashlib
import json
from datetime import UTC, datetime, timedelta

import base58
import httpx
import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from websockets.asyncio.server import serve

from dtelecom_server import (
    CloudApiError,
    CloudClient,
    DataPacketKind,
    NodeApiError,
    RoomNotLiveError,
    WebhookReceiver,
    duration_to_minutes,
)
from dtelecom_server.models import ModerationStreamTicket
from dtelecom_server.moderation import ModerationStream

pytestmark = pytest.mark.asyncio
future = (datetime.now(UTC) + timedelta(hours=1)).isoformat()


async def test_grants_costs_and_errors():
    requests = []

    def handler(req):
        requests.append(req)
        assert req.headers["Authorization"] == "Bearer key:secret"
        if req.url.path.endswith("/token"):
            assert json.loads(req.content) == {
                "room_name": "r",
                "identity": "i",
                "duration_minutes": 2,
                "grants": {"can_publish": False},
            }
            return httpx.Response(
                200,
                json={
                    "token": "t",
                    "session_id": "s",
                    "ws_url": "wss://a",
                    "expires_at": future,
                },
            )
        if req.url.path.endswith("/extend"):
            return httpx.Response(
                200,
                json={
                    "token": "t2",
                    "ws_url": "wss://b",
                    "fallback_urls": ["wss://b", "wss://a"],
                    "new_expires_at": future,
                },
            )
        if req.url.path == "/v1/sessions":
            assert req.url.params["limit"] == "5"
            return httpx.Response(
                200,
                json={
                    "sessions": None,
                    "total_microcredits": "10000000000000000000001",
                    "total_usd": "0.000001",
                },
            )
        return httpx.Response(
            429,
            json={"error": "busy", "detail": {"reason": "limit"}, "id": "q"},
            headers={"retry-after": "9"},
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        async with CloudClient(
            "key", "secret", "https://cloud.example", http_client=http
        ) as cloud:
            grant = await cloud.create_token(
                "r", "i", ttl=61, grants={"can_publish": False}
            )
            assert (
                grant.fallback_urls == ["wss://a"]
                and grant.expires_at.utcoffset().total_seconds() == 0
            )
            updated = await cloud.extend_token(grant.session_id, "1h")
            assert updated.fallback_urls == ["wss://b", "wss://a"]
            charges = await cloud.list_sessions("r", limit=5)
            assert (
                charges.total_microcredits == "10000000000000000000001"
                and not charges.sessions
            )
            with pytest.raises(CloudApiError) as caught:
                await cloud.get_session("a/b")
            assert (
                caught.value.code,
                caught.value.status,
                caught.value.retry_after,
                caught.value.id,
            ) == ("busy", 429, 9, "q")
            assert requests[-1].url.raw_path.endswith(b"/a%2Fb")
        assert not http.is_closed


@pytest.mark.parametrize(
    "value,expected", [(61, 2), ("0.5 h", 30), ("1 day", 1440), ("2 MINUTES", 2)]
)
async def test_duration(value, expected):
    assert duration_to_minutes(value) == expected


@pytest.mark.parametrize("value", [True, 0, "2 days", "bogus", float("inf")])
async def test_invalid_duration(value):
    with pytest.raises((ValueError, TypeError)):
        duration_to_minutes(value)


async def test_multi_node_operations():
    calls = []

    def handler(req):
        host = req.url.host
        method = req.url.path.rsplit("/", 1)[-1]
        fields = json.loads(req.content)
        calls.append((host, method, fields))
        if host == "cloud":
            return httpx.Response(
                200,
                json={
                    "token": "node-token",
                    "api_urls": ["https://a", "https://b"],
                    "expires_at": future,
                },
            )
        assert req.headers["Authorization"] == "Bearer node-token"
        if method == "ListParticipants":
            return httpx.Response(
                200,
                json={
                    "participants": [
                        {
                            "identity": host,
                            "sid": "p" + host,
                            "tracks": [{"sid": "t" + host}],
                        }
                    ]
                },
            )
        if method == "MutePublishedTrack":
            return httpx.Response(
                200, json={"track": {"sid": fields["trackSid"], "muted": True}}
            )
        if method == "UpdateRoomMetadata":
            return httpx.Response(
                200, json={"metadata": fields["metadata"], "key": "project"}
            )
        return httpx.Response(200, json=fields)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        room = CloudClient("k", "s", "https://cloud", http_client=http).room_service()
        peers = await room.list_participants("demo")
        assert [p.sid for p in peers] == ["pa", "pb"]
        assert (await room.get_participant("demo", "b")).identity == "b"
        assert calls[-1][0] == "b"
        await room.update_subscriptions("demo", "b", ["ta", "tb"], True)
        assert calls[-1][2]["participantTracks"] == [
            {"participantSid": "pa", "trackSids": ["ta"]},
            {"participantSid": "pb", "trackSids": ["tb"]},
        ]
        assert calls[-1][0] == "b"
        with pytest.raises(ValueError, match="not published"):
            await room.update_subscriptions("demo", "a", ["missing"], True)
        assert (await room.mute_published_track("demo", "b", "tb", True)).muted
        assert (await room.update_room_metadata("demo", "hello")).key == "project"
        await room.update_participant("demo", "b", name="new")
        await room.send_data(
            "demo", b"hi", DataPacketKind.LOSSY, destination_sids=["pb"], topic="topic"
        )
        assert calls[-1][2]["kind"] == "LOSSY" and calls[-1][2]["data"] == "aGk="
        await room.remove_participant("demo", "b")
        await room.delete_room("demo")
        assert sum(c[1] == "admin-token" for c in calls) == 1


async def test_partial_failure_and_empty_rooms():
    status = 503
    empty = False
    calls = []

    def handler(req):
        if req.url.host == "cloud":
            return httpx.Response(
                200,
                json={
                    "token": "n",
                    "api_urls": None if empty else ["https://a", "https://b"],
                    "expires_at": future,
                },
            )
        calls.append(req.url.host)
        if req.url.host == "a":
            return httpx.Response(status, json={"code": "bad", "msg": "test"})
        return httpx.Response(200, json={"participants": []})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        room = CloudClient("k", "s", "https://cloud", http_client=http).room_service()
        assert await room.list_participants("room") == []
        await room.delete_room("room")
        status = 403
        with pytest.raises(NodeApiError) as error:
            await room.send_data("room", b"x")
        assert error.value.status == 403 and calls[-1] == "a"
        empty = True
        assert await room.list_participants("empty") == []
        await room.delete_room("empty")
        with pytest.raises(RoomNotLiveError):
            await room.send_data("empty", b"x")


async def test_webhook_registry_signature_and_exact_bytes():
    key = Ed25519PrivateKey.generate()
    issuer = base58.b58encode(key.public_key().public_bytes_raw()).decode()
    body = b'{ "event": "participant_joined", "room":{"key":"project"}, "participant":{"identity":"alice"} }'

    def signed(private_key=key, **options):
        claims = {
            "iss": issuer,
            "sha256": base64.b64encode(hashlib.sha256(body).digest()).decode(),
            "exp": int(datetime.now(UTC).timestamp()) + 60,
            **options,
        }
        return jwt.encode(claims, private_key, algorithm="EdDSA")

    async def accepted(value):
        return value == issuer

    receiver = WebhookReceiver(registered_node=accepted)
    event = await receiver.receive(body, "Bearer " + signed())
    assert (event.event, event.room.key, event.participant.identity) == (
        "participant_joined",
        "project",
        "alice",
    )
    with pytest.raises(ValueError, match="checksum"):
        await receiver.receive(body + b" ", signed())
    with pytest.raises(jwt.InvalidSignatureError):
        await receiver.receive(body, signed(Ed25519PrivateKey.generate()))
    with pytest.raises(jwt.ExpiredSignatureError):
        await receiver.receive(body, signed(exp=1))

    async def rejected(_):
        return False

    with pytest.raises(ValueError, match="unknown"):
        await WebhookReceiver(registered_node=rejected).receive(body, signed())


async def test_services_wire():
    seen = []

    def handler(req):
        path = req.url.path
        seen.append((req.method, path, req.content))
        if path.endswith("/extend"):
            return httpx.Response(
                200,
                json={"token": "key", "new_expires_at": future, "max_characters": 42},
            )
        if path.endswith("/session"):
            return httpx.Response(
                200,
                json={
                    "token": "key",
                    "session_id": "s",
                    "server_url": "wss://speech",
                    "expires_at": future,
                },
            )
        if path.endswith("/audio") and req.method == "GET":
            return httpx.Response(200, content=b"RIFFabc")
        if "jobs" in path:
            return httpx.Response(200, json={"id": "id", "status": "queued"})
        if req.method == "POST":
            assert req.headers["Idempotency-Key"] == "key"
        kind = (
            "vision"
            if "vision" in path
            else "translation"
            if "translation" in path
            else "moderation-audio"
        )
        return httpx.Response(
            200,
            json={
                "id": "id",
                "kind": kind,
                "status": "running",
                "charged_microcredits": "0",
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        c = CloudClient("k", "s", "https://cloud", http_client=http)
        assert (
            await c.stt.create_session("1m", language="en", webrtc_session_id="s")
        ).stream_url == "wss://speech/v1/stream"
        assert (await c.stt.extend("s", "2m")).session_key == "key"
        assert (await c.tts.create_session(40, voice="m")).token == "key"
        assert (await c.tts.extend("s", 2)).max_characters == 42
        await c.transcriptions.create(b"abc", idempotency_key="key", diarize=False)
        assert b"false" in seen[-1][2]
        await c.transcriptions.get("id")
        await c.transcriptions.delete("id")
        await c.wav.create(
            "<speak>text</speak>",
            idempotency_key="key",
            input_format="ssml",
            watermark=True,
            dictionary={"en": {"RTC": "R T C"}},
        )
        assert json.loads(seen[-1][2])["watermark"] is True
        await c.wav.get("id")
        async with c.wav.download("id") as response:
            assert await response.aread() == b"RIFFabc"
        await c.wav.delete("id")
        await c.translate("hello", "el", idempotency_key="key")
        await c.get_translation("id")
        await c.vision.snapshot(b"abc", idempotency_key="key", webrtc_session_id="s")
        assert b'name="session_id"' in seen[-1][2]
        await c.vision.get("id")
        await c.moderation.audio(b"xx", language="en", idempotency_key="key")
        await c.moderation.video_frame(b"image", idempotency_key="key")
        await c.moderation.get("id")
        with pytest.raises(ValueError):
            await c.vision.snapshot(b"x", idempotency_key="bad key")


async def test_moderation_socket():
    async def handler(ws):
        assert json.loads(await ws.recv()) == {"type": "auth", "token": "ticket"}
        await ws.send(
            json.dumps({"type": "ready", "protocol": "dtelecom.moderation.v1"})
        )
        for kind in ("audio", "video"):
            meta = json.loads(await ws.recv())
            assert (meta["id"], meta["kind"]) == ("key", kind)
            assert await ws.recv() == b"xx"
            response = {
                "id": "key",
                "kind": "moderation-" + kind,
                "status": "running",
                "charged_microcredits": "0",
            }
            await ws.send(
                json.dumps({"type": "result", "id": "key", "request": response})
            )

    async with serve(handler, "127.0.0.1", 0) as srv:
        port = srv.sockets[0].getsockname()[1]
        ticket = ModerationStreamTicket(
            token="ticket",
            websocket_url=f"ws://127.0.0.1:{port}",
            expires_at=future,
            protocol="dtelecom.moderation.v1",
            max_inflight=1,
            audio_format="pcm",
            sample_rate=16000,
            channels=1,
            max_audio_seconds=30,
        )
        async with await ModerationStream.connect(ticket) as stream:
            assert (await stream.send_audio("key", b"xx")).kind == "moderation-audio"
            assert (
                await stream.send_video_frame("key", b"xx")
            ).kind == "moderation-video"


async def test_mesh_prefers_local_owner_for_listing_and_participant_commands():
    calls = []
    owners_visible = True

    def handler(req):
        node = req.url.host
        method = req.url.path.rsplit("/", 1)[-1]
        if node == "cloud":
            return httpx.Response(
                200,
                json={
                    "token": "admin",
                    "api_urls": ["https://a", "https://b"],
                    "expires_at": future,
                },
            )
        calls.append((node, method, json.loads(req.content)))
        if method == "ListParticipants":
            if not owners_visible and node == "b":
                return httpx.Response(503)
            participants = [
                {
                    "identity": "first",
                    "sid": "p1",
                    "relayed": node != "a",
                    "name": "first",
                    "tracks": [{"sid": "local_track"}] if node == "a" else [],
                },
                {
                    "identity": "second",
                    "sid": "p2",
                    "relayed": node != "b",
                    "name": "mirrored" if node == "a" else "owner",
                },
            ]
            return httpx.Response(200, json={"participants": participants})
        return httpx.Response(200, json={"sid": "p2", "name": "updated"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        room = CloudClient("k", "s", "https://cloud", http_client=http).room_service()
        assert [(p.sid, p.name) for p in await room.list_participants("room")] == [
            ("p1", "first"),
            ("p2", "owner"),
        ]
        await room.update_participant("room", "second", name="updated")
        assert calls[-1][:2] == ("b", "UpdateParticipant")
        await room.update_subscriptions("room", "second", ["local_track"], True)
        assert calls[-1] == (
            "b",
            "UpdateSubscriptions",
            {
                "room": "room",
                "identity": "second",
                "subscribe": True,
                "participantTracks": [
                    {"participantSid": "p1", "trackSids": ["local_track"]}
                ],
            },
        )
        owners_visible = False
        assert len(await room.list_participants("room")) == 2
        with pytest.raises(NodeApiError, match="owner is unavailable"):
            await room.remove_participant("room", "second")
        assert all(method != "RemoveParticipant" for _, method, _ in calls)


async def test_owner_lookup_refreshes_after_move_and_mutates_once():
    admin_calls = 0
    moved = False
    mutations = []

    def handler(req):
        nonlocal admin_calls
        node = req.url.host
        method = req.url.path.rsplit("/", 1)[-1]
        if node == "cloud":
            admin_calls += 1
            urls = ["https://a", "https://b"] if moved else ["https://a"]
            return httpx.Response(
                200, json={"token": "admin", "api_urls": urls, "expires_at": future}
            )
        if method == "ListParticipants":
            return httpx.Response(
                200,
                json={
                    "participants": [
                        {
                            "identity": "alice",
                            "sid": "p1",
                            "relayed": moved and node == "a",
                        }
                    ]
                },
            )
        mutations.append((node, method))
        return httpx.Response(200, json={"identity": "alice", "sid": "p1"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        rooms = CloudClient("k", "s", "https://cloud", http_client=http).room_service()
        await rooms.list_participants("r")
        moved = True
        await rooms.update_participant("r", "alice", name="Alice")
        assert admin_calls == 2
        assert mutations == [("b", "UpdateParticipant")]
