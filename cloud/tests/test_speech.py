import asyncio
import json
from contextlib import aclosing
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from websockets.asyncio.server import serve

from dtelecom_server.speech import SpeechCredentials, SpeechError, STTStream, TTSStream


@pytest.mark.asyncio
async def test_stt_preserves_utterance_metadata_and_requires_ready_for_finalize():
    received = []

    async def handler(ws):
        received.append(json.loads(await ws.recv()))
        await ws.send(json.dumps({"type": "ready", "finalize": True}))
        received.append(await ws.recv())
        received.append(json.loads(await ws.recv()))
        for kind in ["transcription_partial", "partial_end", "transcription"]:
            await ws.send(
                json.dumps({"type": kind, "utterance_id": "u", "revision": 2})
            )
        await ws.wait_closed()

    async with serve(handler, "127.0.0.1", 0) as server:
        url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        stream = STTStream(
            SpeechCredentials(server_url=url, session_key="once"), partials=True
        )
        await stream.send_audio(b"\0\0" * 320)
        assert not await stream.finalize()
        await stream.start()
        events = aiter(stream)
        try:
            assert (await anext(events))["type"] == "ready"
            assert await stream.finalize()
            for kind in ["transcription_partial", "partial_end", "transcription"]:
                event = await asyncio.wait_for(anext(events), 2)
                assert (event["type"], event["utterance_id"]) == (kind, "u")
        finally:
            await stream.close()
        assert received[0]["partials"] and received[0]["session_key"] == "once"
        assert len(received[1]) == 640 and received[2]["type"] == "finalize"


@pytest.mark.asyncio
async def test_cancelled_generation_waits_for_clear_and_discards_late_audio():
    async def handler(ws):
        await ws.recv()
        assert json.loads(await ws.recv())["text"] == "first"
        await ws.send(b"first")
        assert json.loads(await ws.recv()) == {"type": "clear"}
        await ws.send(b"late")
        await ws.send('{"type":"cleared"}')
        assert json.loads(await ws.recv())["text"] == "second"
        await ws.send(b"second")
        await ws.send('{"type":"done"}')
        await ws.wait_closed()

    async with serve(handler, "127.0.0.1", 0) as server:
        url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        tts = TTSStream(SpeechCredentials(server_url=url, session_key="single"))
        try:
            async with aclosing(tts.synthesize("first")) as stream:
                assert await anext(stream) == b"first"
            assert [x async for x in tts.synthesize("second")] == [b"second"]
        finally:
            await tts.close()


@pytest.mark.asyncio
async def test_watermark_requires_negotiation_and_ack_before_audio():
    async def handler(ws):
        await ws.recv()
        assert json.loads(await ws.recv()) == {"type": "capabilities"}
        await ws.send(
            '{"type":"capabilities","ssml_profiles":["dtelecom-ssml-v1"],"watermark":true}'
        )
        request = json.loads(await ws.recv())
        assert request["input_format"] == "ssml" and request["watermark"]
        await ws.send(b"unmarked")
        await ws.recv()
        await ws.send('{"type":"cleared"}')
        await ws.wait_closed()

    async with serve(handler, "127.0.0.1", 0) as server:
        url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        tts = TTSStream(
            SpeechCredentials(server_url=url, session_key="single"), watermark=True
        )
        try:
            with pytest.raises(SpeechError, match="Watermark"):
                await anext(tts.synthesize("<speak>hello</speak>", input_format="ssml"))
        finally:
            await tts.close()


@pytest.mark.asyncio
async def test_cloud_character_extension_uses_issued_session_and_key():
    messages = []

    async def handler(ws):
        messages.append(json.loads(await ws.recv()))
        messages.append(json.loads(await ws.recv()))
        messages.append(json.loads(await ws.recv()))
        await ws.send('{"type":"done"}')
        await ws.wait_closed()

    async with serve(handler, "127.0.0.1", 0) as server:
        url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        expiry = datetime.now(UTC) + timedelta(minutes=30)

        class Service:
            async def create_session(self, **kwargs):
                assert kwargs["webrtc_session_id"] == "room-session"
                return SimpleNamespace(
                    session_id="speech", token="a", stream_url=url, expires_at=expiry
                )

            async def extend(self, session_id, amount):
                assert session_id == "speech" and amount == 7
                return SimpleNamespace(token="b", expires_at=expiry, max_characters=12)

        credentials = SpeechCredentials(
            cloud=SimpleNamespace(tts=Service()), webrtc_session_id="room-session"
        )
        tts = TTSStream(credentials, characters=5, extend_when_characters_left=2)
        try:
            assert [x async for x in tts.synthesize("0123456789")] == []
        finally:
            await tts.close()
        assert messages[1] == {"type": "extend", "session_key": "b"}
        assert messages[2]["text"] == "0123456789"
