import asyncio
import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import httpx
import pytest
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

from dtelecom_server import speech
from dtelecom_server.http import CloudApiError

pytestmark = pytest.mark.asyncio


def expiry(seconds):
    return datetime.now(UTC) + timedelta(seconds=seconds)


class Issuer:
    def __init__(self, url, *, ttl=3600, outcomes=()):
        self.url, self.ttl = url, ttl
        self.outcomes = list(outcomes)
        self.opens = 0
        self.extensions = []
        self.started = asyncio.Event()
        self.allow_extension = asyncio.Event()
        self.allow_extension.set()
        self.limit = 0

    async def create_session(self, **kwargs):
        self.opens += 1
        self.limit = kwargs.get("max_characters", 0)
        return SimpleNamespace(
            session_id="session",
            stream_url=self.url or "wss://speech.invalid/v1/stream",
            token="initial",
            expires_at=expiry(self.ttl),
        )

    async def extend(self, session_id, amount):
        self.extensions.append(amount)
        self.started.set()
        await self.allow_extension.wait()
        if self.outcomes:
            result = self.outcomes.pop(0)
            if result is not None:
                raise result
        self.limit += amount
        return SimpleNamespace(
            token="renewed", expires_at=expiry(3600), max_characters=self.limit
        )


class Socket:
    close_code = None

    def __init__(self):
        self.messages = []
        self.closed = asyncio.Event()

    async def send(self, raw):
        self.messages.append(json.loads(raw))

    async def close(self):
        self.close_code = 1000
        self.closed.set()


async def lease_for(service, socket, *, kind="tts", amount=10, margin=4):
    credentials = speech.SpeechCredentials(cloud=SimpleNamespace(**{kind: service}))
    lease = speech._Lease(credentials, kind, amount, margin)
    await lease.open("en")
    lease.attach(socket)
    return lease


async def test_failed_prefetch_preserves_paid_allowance_and_foreground_recovers():
    service, socket = (
        Issuer("", outcomes=[CloudApiError(429, "rate_limited")]),
        Socket(),
    )
    lease = await lease_for(service, socket)
    try:
        await lease.reserve(7)
        await service.started.wait()
        await lease.reserve(1)
        await lease.reserve(2)
        assert service.extensions == [10] and not socket.messages
        await lease.reserve(4)
        assert service.extensions == [10, 10]
        assert socket.messages == [{"type": "extend", "session_key": "renewed"}]
    finally:
        await lease.close()


async def test_timer_and_text_share_one_extension_and_new_expiry():
    service, socket = Issuer("", ttl=121), Socket()
    service.allow_extension.clear()
    lease = await lease_for(service, socket)
    try:
        await lease.reserve(7)
        await service.started.wait()
        # Fire the previous window timer while a prepaid character hold is pending.
        lease._timer.cancel()
        lease._on_timer()
        pending_text = asyncio.create_task(lease.reserve(4))
        await asyncio.sleep(0)
        service.allow_extension.set()
        await pending_text
        assert service.extensions == [10] and len(socket.messages) == 1
        assert lease._timer.when() - asyncio.get_running_loop().time() > 3400
    finally:
        await lease.close()


async def test_uncertain_extension_does_not_replay_and_expires_with_original_error():
    unknown = httpx.ReadTimeout("response lost")
    service, socket = Issuer("", ttl=0.08, outcomes=[unknown]), Socket()
    lease = await lease_for(service, socket)
    try:
        await service.started.wait()
        await lease.reserve(4)
        for _ in range(2):
            with pytest.raises(httpx.ReadTimeout):
                await lease.reserve(8)
        await asyncio.wait_for(socket.closed.wait(), 2)
        assert lease.error is unknown and service.extensions == [10]
    finally:
        await lease.close()


async def test_retryable_stt_renewal_keeps_socket_until_success_or_expiry(monkeypatch):
    monkeypatch.setattr(speech, "_RENEW_RETRY_SECONDS", 0.015)
    service, socket = (
        Issuer("", ttl=2, outcomes=[CloudApiError(503, "no_servers_available")]),
        Socket(),
    )
    lease = await lease_for(service, socket, kind="stt", amount=2, margin=1)
    try:
        await service.started.wait()
        assert not socket.closed.is_set()
        async with asyncio.timeout(2):
            while not socket.messages:
                await asyncio.sleep(0.005)
        assert service.extensions == [120, 120] and not socket.closed.is_set()
    finally:
        await lease.close()

    service = Issuer(
        "", ttl=0.05, outcomes=[CloudApiError(429, "rate_limited", retry_after=4)]
    )
    socket = Socket()
    lease = await lease_for(service, socket, kind="stt", amount=2, margin=1)
    try:
        await service.started.wait()
        assert not socket.closed.is_set()
        await asyncio.wait_for(socket.closed.wait(), 2)
        assert isinstance(lease.error, CloudApiError)
        assert service.extensions == [120]
    finally:
        await lease.close()


@pytest.mark.parametrize(
    "first,retries",
    [
        (CloudApiError(503, "no_servers_available"), True),
        (CloudApiError(429, "rate_limited"), True),
        (httpx.ConnectTimeout("before request"), True),
        (httpx.ReadTimeout("lost response"), False),
        (CloudApiError(502, "upstream_failure"), False),
        (CloudApiError(402, "insufficient_balance"), False),
    ],
)
async def test_stt_grant_retry_requires_definitive_rejection(
    monkeypatch, first, retries
):
    monkeypatch.setattr(speech, "_CONNECT_RETRY_SECONDS", 0.01)

    async def handler(ws):
        await ws.recv()
        await ws.send('{"type":"ready"}')
        await ws.wait_closed()

    async with serve(handler, "127.0.0.1", 0) as server:

        class Service(Issuer):
            async def create_session(self, **kwargs):
                if not self.opens:
                    self.opens += 1
                    raise first
                return await super().create_session(**kwargs)

        service = Service(f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}")
        stream = speech.STTStream(
            speech.SpeechCredentials(cloud=SimpleNamespace(stt=service))
        )
        try:
            await stream.start()
            result = anext(aiter(stream))
            if retries:
                assert (await asyncio.wait_for(result, 2))["type"] == "ready"
                assert service.opens == 2
            else:
                with pytest.raises(type(first)) as caught:
                    await asyncio.wait_for(result, 2)
                assert caught.value is first and service.opens == 1
        finally:
            await stream.close()


async def test_remote_idle_close_cancels_renewal_and_next_call_opens_fresh():
    first_closed = asyncio.Event()
    calls = []

    async def handler(ws):
        await ws.recv()
        calls.append(ws)
        if len(calls) == 1:
            await ws.close()
            first_closed.set()
        else:
            await ws.recv()
            await ws.send('{"type":"done"}')
            await ws.wait_closed()

    async with serve(handler, "127.0.0.1", 0) as server:
        service = Issuer(
            f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}", ttl=120.08
        )
        tts = speech.TTSStream(
            speech.SpeechCredentials(cloud=SimpleNamespace(tts=service))
        )
        try:
            await tts.warmup()
            await first_closed.wait()
            async with asyncio.timeout(2):
                while tts._ws is not None:
                    await asyncio.sleep(0)
            await asyncio.sleep(0.1)
            assert not service.extensions and service.opens == 1
            assert [audio async for audio in tts.synthesize("next turn")] == []
            assert service.opens == 2
        finally:
            await tts.close()


async def test_close_retires_opening_and_queued_operations_but_allows_fresh_start():
    issuing = asyncio.Event()
    calls = []

    async def handler(ws):
        await ws.recv()
        calls.append(ws)
        await ws.wait_closed()

    async with serve(handler, "127.0.0.1", 0) as server:

        class Service(Issuer):
            async def create_session(self, **kwargs):
                if not issuing.is_set():
                    issuing.set()
                    await asyncio.Future()
                return await super().create_session(**kwargs)

        service = Service(f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}")
        tts = speech.TTSStream(
            speech.SpeechCredentials(cloud=SimpleNamespace(tts=service))
        )
        opening = asyncio.create_task(tts.warmup())
        await issuing.wait()
        queued = asyncio.create_task(tts.warmup())
        await asyncio.sleep(0)
        await tts.close()
        with pytest.raises(asyncio.CancelledError):
            await opening
        with pytest.raises(speech.SpeechError, match="closed"):
            await queued
        assert not calls and tts._ws is None
        try:
            await tts.warmup()
            assert tts._ws is not None and service.opens == 1
        finally:
            await tts.close()


async def test_uncertain_synthesis_is_submitted_once():
    requests = []

    async def handler(ws):
        await ws.recv()
        requests.append(json.loads(await ws.recv())["text"])
        await ws.close()

    async with serve(handler, "127.0.0.1", 0) as server:
        service = Issuer(f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}")
        tts = speech.TTSStream(
            speech.SpeechCredentials(cloud=SimpleNamespace(tts=service))
        )
        try:
            with pytest.raises(ConnectionClosed):
                await anext(tts.synthesize("one billed request"))
            assert requests == ["one billed request"] and service.opens == 1
        finally:
            await tts.close()


async def test_close_releases_suspended_synthesis_for_fresh_call():
    requests = []

    async def handler(ws):
        await ws.recv()
        text = json.loads(await ws.recv())["text"]
        requests.append(text)
        await ws.send(text.encode())
        if text == "fresh":
            await ws.send('{"type":"done"}')
        await ws.wait_closed()

    async with serve(handler, "127.0.0.1", 0) as server:
        service = Issuer(f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}")
        tts = speech.TTSStream(
            speech.SpeechCredentials(cloud=SimpleNamespace(tts=service))
        )
        old = tts.synthesize("paused")
        try:
            assert await anext(old) == b"paused"
            await tts.close()
            async with asyncio.timeout(2):
                assert [chunk async for chunk in tts.synthesize("fresh")] == [b"fresh"]
            assert requests == ["paused", "fresh"] and service.opens == 2
            await old.aclose()
            assert tts._ws is not None
        finally:
            await old.aclose()
            await tts.close()
