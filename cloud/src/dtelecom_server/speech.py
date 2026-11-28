"""Asynchronous clients for authenticated dTelecom streaming speech sessions."""

from __future__ import annotations

import asyncio
import json
import time
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import suppress
from datetime import datetime
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit, urlunsplit

import httpx
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed

from .http import CloudApiError

if TYPE_CHECKING:
    from . import CloudClient


class SpeechError(Exception):
    """A speech service rejected the request or its response was invalid."""


def _stream_url(origin: str) -> str:
    url = urlsplit(origin)
    scheme = {"http": "ws", "https": "wss", "ws": "ws", "wss": "wss"}.get(url.scheme)
    if (
        not scheme
        or not url.hostname
        or url.username
        or url.password
        or url.path.rstrip("/") not in ("", "/v1/stream")
    ):
        raise ValueError("Expected a speech server origin or /v1/stream URL")
    return urlunsplit((scheme, url.netloc, "/v1/stream", url.query, ""))


class SpeechCredentials:
    """Cloud session issuer or a single-use speech key and optional refresh callback."""

    def __init__(
        self,
        *,
        cloud: CloudClient | None = None,
        webrtc_session_id: str | None = None,
        server_url: str | None = None,
        session_key: str | None = None,
        get_session_key: Callable[[], Awaitable[tuple[str, str]]] | None = None,
    ):
        if cloud is None and not (server_url and session_key):
            raise ValueError(
                "Provide a Cloud client or both server_url and session_key"
            )
        if cloud is not None and (server_url or session_key or get_session_key):
            raise ValueError("Choose one credential source")
        self.cloud = cloud
        self.webrtc_session_id = webrtc_session_id
        self._url = server_url
        self._key = session_key
        self._refresh = get_session_key
        self._lock = asyncio.Lock()

    async def _external_grant(self) -> tuple[str, str]:
        async with self._lock:
            if self._key and self._url:
                key, self._key = self._key, None
                return self._url, key
            if self._refresh:
                return await self._refresh()
            raise SpeechError("A new connection needs a fresh session key")


def _expiration(value: datetime | str) -> float:
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    return value.timestamp()


_RENEW_RETRY_SECONDS = 15.0
_CONNECT_RETRY_SECONDS = 1.0


def _safe_retry(exc: Exception) -> bool:
    # Speech grant writes have no idempotency key. Retry only when the request
    # didn't leave the client or the Cloud explicitly declined it.
    return isinstance(
        exc, (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout)
    ) or (
        isinstance(exc, CloudApiError)
        and (
            exc.status == 429
            or (exc.status == 503 and exc.code == "no_servers_available")
        )
    )


def _retry_delay(exc: Exception, minimum: float) -> float:
    return max(minimum, (exc.retry_after or 0) if isinstance(exc, CloudApiError) else 0)


class _Lease:
    def __init__(
        self, credentials: SpeechCredentials, kind: str, amount: int, margin: int
    ):
        if amount <= 0 or margin <= 0 or (kind == "stt" and margin >= amount):
            raise ValueError("Invalid speech session reservation or renewal threshold")
        self.credentials = credentials
        self.kind, self.amount, self.margin = kind, amount, margin
        self.session_id: str | None = None
        self.expires = 0.0
        self._limit = amount
        self._used = 0
        self._timer: asyncio.TimerHandle | None = None
        self._extension: asyncio.Task | None = None
        self._expiry_close: asyncio.Task | None = None
        self._last_issue: Exception | None = None
        self._retry_at = 0.0
        self.error: Exception | None = None
        self.socket: ClientConnection | None = None

    async def open(self, language: str, voice: str | None = None) -> tuple[str, str]:
        cloud = self.credentials.cloud
        if cloud is None:
            return await self.credentials._external_grant()
        common = {"language": language}
        if self.credentials.webrtc_session_id:
            common["webrtc_session_id"] = self.credentials.webrtc_session_id
        if self.kind == "stt":
            session = await cloud.stt.create_session(
                duration=self.amount * 60, **common
            )
        else:
            session = await cloud.tts.create_session(
                max_characters=self.amount, voice=voice, **common
            )
        self.session_id = session.session_id
        self.expires = _expiration(session.expires_at)
        return session.stream_url or session.server_url, session.token

    def attach(self, socket: ClientConnection) -> None:
        self.socket = socket
        self._schedule()

    def _schedule(self) -> None:
        if self._timer:
            self._timer.cancel()
        if (
            not self.session_id
            or not self.socket
            or self.socket.close_code is not None
            or self.error
        ):
            return
        margin_seconds = self.margin * 60 if self.kind == "stt" else 120
        due = min(self.expires, max(self.expires - margin_seconds, self._retry_at))
        if self._extension or (self._last_issue and not _safe_retry(self._last_issue)):
            due = self.expires
        self._timer = asyncio.get_running_loop().call_later(
            max(0, due - time.time()), self._on_timer
        )

    def _on_timer(self) -> None:
        self._timer = None
        if not self.socket or self.socket.close_code is not None:
            return
        if time.time() >= self.expires:
            self.error = self._last_issue or SpeechError("Speech session expired")
            self._expiry_close = asyncio.create_task(self.socket.close())
        else:
            self._begin_extension(self.amount)

    def _begin_extension(self, amount: int) -> asyncio.Task:
        if not self._extension:
            self._extension = asyncio.create_task(self._run_extension(amount))
            self._schedule()
        return self._extension

    async def _run_extension(self, amount: int) -> None:
        socket, cloud = self.socket, self.credentials.cloud
        assert socket and cloud and self.session_id
        try:
            try:
                if self.kind == "stt":
                    result = await cloud.stt.extend(self.session_id, amount * 60)
                else:
                    tts_result = await cloud.tts.extend(self.session_id, amount)
                    if tts_result.max_characters <= self._limit:
                        raise SpeechError("Cloud did not increase the TTS allowance")
                    self._limit = tts_result.max_characters
                    result = tts_result
                self.expires = _expiration(result.expires_at)
            except Exception as exc:  # noqa: BLE001 - surfaced to the consumer at the hold boundary
                self._last_issue = exc
                self._retry_at = time.time() + _retry_delay(exc, _RENEW_RETRY_SECONDS)
                return
            if self.socket is not socket or self.error:
                return
            try:
                await _send(socket, type="extend", session_key=result.token)
            except (ConnectionClosed, OSError) as exc:
                # The hold was already extended. Retrying the Cloud write could
                # charge twice even though the socket failed to receive its key.
                self.error = self._last_issue = exc
                await socket.close()
                return
            self._last_issue = None
            self._retry_at = time.time() + _RENEW_RETRY_SECONDS
        finally:
            self._extension = None
            self._schedule()

    async def reserve(self, characters: int) -> None:
        if not self.session_id:
            return
        while self._used + characters > self._limit:
            if (
                self.error
                or not self.socket
                or self.socket.close_code is not None
                or time.time() >= self.expires
            ):
                raise (
                    self.error
                    or self._last_issue
                    or SpeechError("Speech session ended")
                )
            if self._last_issue and (
                not _safe_retry(self._last_issue)
                or (
                    isinstance(self._last_issue, CloudApiError)
                    and self._last_issue.retry_after
                    and time.time() < self._retry_at
                )
            ):
                raise self._last_issue
            needed = self._used + characters + self.margin - self._limit
            await asyncio.shield(self._begin_extension(max(self.amount, needed)))
            if self._last_issue:
                raise self._last_issue
        if (
            self.error
            or not self.socket
            or self.socket.close_code is not None
            or time.time() >= self.expires
        ):
            raise self.error or self._last_issue or SpeechError("Speech session ended")
        self._used += characters
        if self._limit - self._used < self.margin and (
            not self._last_issue
            or (_safe_retry(self._last_issue) and time.time() >= self._retry_at)
        ):
            self._begin_extension(self.amount)

    async def close(self) -> None:
        self.socket = None
        if self._timer:
            self._timer.cancel()
        if self._extension:
            self._extension.cancel()
            await asyncio.gather(self._extension, return_exceptions=True)
        if self._expiry_close:
            await asyncio.gather(self._expiry_close, return_exceptions=True)


async def _send(socket: ClientConnection, **fields: Any) -> None:
    await socket.send(json.dumps(fields))


def _control(raw: str) -> dict[str, Any]:
    msg = json.loads(raw)
    if not isinstance(msg, dict):
        raise SpeechError("Unexpected control message")
    if msg.get("type") == "error" or msg.get("error"):
        raise SpeechError(
            str(msg.get("message") or msg.get("error") or "Speech service error")
        )
    return msg


class STTStream:
    """One speaker's 16 kHz mono PCM16 input and ordered speech service events."""

    def __init__(
        self,
        credentials: SpeechCredentials,
        *,
        language: str = "auto",
        force_whisper: bool = False,
        partials: bool = False,
        smart_turn: bool = False,
        minutes: int = 10,
        extend_when_minutes_left: int = 2,
    ):
        self.credentials, self.language = credentials, language
        self.force_whisper, self.partials, self.smart_turn = (
            force_whisper,
            partials,
            smart_turn,
        )
        self.minutes, self.margin = minutes, extend_when_minutes_left
        self._events: asyncio.Queue = asyncio.Queue(256)
        self._task: asyncio.Task | None = None
        self._ws: ClientConnection | None = None
        self._send_lock = asyncio.Lock()
        self._ready = self._can_finalize = self._closed = False
        self._pending: deque[bytes] = deque()
        self._pending_size = 0
        self._failure: Exception | None = None

    def _config(self) -> dict[str, Any]:
        result = {
            "language": self.language,
            "partials": self.partials,
            "smart_turn": self.smart_turn,
        }
        if self.force_whisper:
            result["model"] = "whisper"
        return result

    async def start(self) -> None:
        if self._closed:
            raise SpeechError("Recognition stream is closed")
        if self._task is None:
            self._task = asyncio.create_task(self._run())

    async def send_audio(self, pcm: bytes) -> None:
        if self._failure:
            raise self._failure
        if self._closed:
            raise SpeechError("Recognition stream is closed")
        if len(pcm) % 2:
            raise ValueError("PCM16 frames must contain complete samples")
        if not pcm:
            return
        async with self._send_lock:
            if self._ready and self._ws:
                try:
                    await self._ws.send(pcm)
                    return
                except ConnectionClosed:
                    # The peer may already have received this frame.
                    self._ready = False
                    return
            chunk = bytes(pcm[-160000:])
            self._pending.append(chunk)
            self._pending_size += len(chunk)
            while self._pending_size > 160000:
                self._pending_size -= len(self._pending.popleft())

    async def _run(self) -> None:
        delay = _CONNECT_RETRY_SECONDS
        try:
            while not self._closed:
                lease = _Lease(self.credentials, "stt", self.minutes, self.margin)
                try:
                    try:
                        url, key = await lease.open(self.language)
                    except Exception as exc:  # noqa: BLE001 - credential callbacks may raise application errors
                        if not _safe_retry(exc):
                            self._failure = exc
                            await self._events.put(exc)
                            return
                        await asyncio.sleep(_retry_delay(exc, delay))
                        delay = min(delay * 2, 30)
                        continue
                    async with connect(_stream_url(url), open_timeout=10) as ws:
                        self._ws = ws
                        await _send(
                            ws, type="config", session_key=key, **self._config()
                        )
                        lease.attach(ws)
                        while True:
                            try:
                                raw = await asyncio.wait_for(
                                    ws.recv(), 5 if self._ready else 15
                                )
                            except TimeoutError:
                                if not self._ready:
                                    raise SpeechError(
                                        "Speech server did not acknowledge configuration"
                                    )
                                await _send(ws, type="ping")
                                continue
                            if isinstance(raw, bytes):
                                raise SpeechError("Unexpected binary response from STT")
                            msg = _control(raw)
                            if msg.get("type") == "ready":
                                delay = _CONNECT_RETRY_SECONDS
                                async with self._send_lock:
                                    self._can_finalize = msg.get("finalize") is True
                                    while self._pending:
                                        chunk = self._pending.popleft()
                                        self._pending_size -= len(chunk)
                                        await ws.send(chunk)
                                    self._ready = True
                            if msg.get("type") != "pong":
                                await self._events.put(msg)
                except (ConnectionClosed, OSError):
                    if lease.error:
                        raise lease.error
                finally:
                    self._ready = self._can_finalize = False
                    self._ws = None
                    await lease.close()
                if not self._closed:
                    await asyncio.sleep(delay)
                    delay = min(delay * 2, 30)
        except Exception as exc:  # noqa: BLE001 - deliver the task failure to the event iterator
            self._failure = exc
            await self._events.put(exc)

    async def set_language(self, language: str, force_whisper: bool = False) -> None:
        self.language, self.force_whisper = language, force_whisper
        if self._ws and self._ready:
            await _send(self._ws, type="config", **self._config())

    async def finalize(self) -> bool:
        if not self._ws or not self._ready or not self._can_finalize:
            return False
        await _send(self._ws, type="finalize")
        return True

    async def __aiter__(self) -> AsyncIterator[dict[str, Any]]:
        while not self._closed:
            event = await self._events.get()
            if event is None:
                return
            if isinstance(event, Exception):
                raise event
            yield event

    async def close(self) -> None:
        self._closed = True
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        self._pending.clear()
        self._pending_size = 0
        while not self._events.empty():
            self._events.get_nowait()
        self._events.put_nowait(None)


class TTSStream:
    """Reusable, sequential synthesis socket returning 48 kHz mono PCM16."""

    def __init__(
        self,
        credentials: SpeechCredentials,
        *,
        voice: str = "M5",
        language: str = "en",
        speed: float = 1.0,
        watermark: bool = False,
        characters: int = 2000,
        extend_when_characters_left: int = 500,
    ):
        self.credentials = credentials
        self.voice, self.language, self.speed, self.watermark = (
            voice,
            language,
            speed,
            watermark,
        )
        self.characters, self.margin = characters, extend_when_characters_left
        self._ws: ClientConnection | None = None
        self._lease: _Lease | None = None
        self._capabilities: dict[str, Any] | None = None
        self._lock = asyncio.Lock()
        self._generation = 0
        self._opening: asyncio.Task | None = None
        self._watcher: asyncio.Task | None = None

    async def _connect(self, generation: int) -> ClientConnection:
        if generation != self._generation:
            raise SpeechError("Synthesis operation was closed")
        if self._ws and self._ws.close_code is None:
            return self._ws
        opening = self._opening = asyncio.create_task(self._open())
        try:
            return await opening
        finally:
            if self._opening is opening:
                self._opening = None

    async def _open(self) -> ClientConnection:
        if self._ws:
            await self._discard(self._ws)
        lease = _Lease(self.credentials, "tts", self.characters, self.margin)
        url, key = await lease.open(self.language, self.voice)
        ws = await connect(_stream_url(url), open_timeout=10)
        try:
            await _send(
                ws,
                session_key=key,
                config={
                    "voice": self.voice,
                    "lang_code": self.language,
                    "speed": self.speed,
                },
            )
            lease.attach(ws)
            self._lease, self._ws = lease, ws
            self._watcher = asyncio.create_task(self._watch(ws))
            return ws
        except BaseException:
            await lease.close()
            await ws.close()
            raise

    async def _watch(self, ws: ClientConnection) -> None:
        await ws.wait_closed()
        await self._discard(ws)

    async def _discard(self, ws: ClientConnection) -> None:
        if self._ws is not ws:
            return
        lease, watcher = self._lease, self._watcher
        self._ws = self._lease = self._watcher = self._capabilities = None
        if watcher and watcher is not asyncio.current_task():
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)
        if lease:
            await lease.close()
        with suppress(ConnectionClosed):
            await ws.close()

    async def _capable(self, ws: ClientConnection, ssml: bool) -> None:
        if not (ssml or self.watermark):
            return
        if self._capabilities is None:
            await _send(ws, type="capabilities")
            async with asyncio.timeout(5):
                while True:
                    raw = await ws.recv()
                    if isinstance(raw, bytes):
                        raise SpeechError("Unexpected audio during negotiation")
                    msg = _control(raw)
                    if msg.get("type") == "capabilities":
                        self._capabilities = msg
                        break
        if ssml and "dtelecom-ssml-v1" not in self._capabilities.get(
            "ssml_profiles", []
        ):
            raise SpeechError("Server does not support dtelecom-ssml-v1")
        if self.watermark and self._capabilities.get("watermark") is not True:
            raise SpeechError("Server does not support watermarking")

    async def warmup(self) -> None:
        generation = self._generation
        async with self._lock:
            await self._capable(await self._connect(generation), False)

    async def synthesize(
        self,
        text: str,
        *,
        voice: str | None = None,
        language: str | None = None,
        speed: float | None = None,
        input_format: str = "text",
    ) -> AsyncIterator[bytes]:
        if input_format not in ("text", "ssml"):
            raise ValueError("Unsupported synthesis input format")
        generation = self._generation
        async with self._lock:
            ws = await self._connect(generation)
            ssml = input_format == "ssml"
            await self._capable(ws, ssml)
            if self._ws is not ws or self._lease is None:
                raise SpeechError("Synthesis connection closed")
            await self._lease.reserve(len(text if ssml else text.strip()))
            msg = {
                "text": text,
                "voice": voice or self.voice,
                "lang_code": language or self.language,
                "speed": self.speed if speed is None else speed,
            }
            if ssml:
                msg["input_format"] = "ssml"
            if self.watermark:
                msg["watermark"] = True
            done = False
            confirmed = False
            try:
                await ws.send(json.dumps(msg))
            except BaseException:
                await self._discard(ws)
                raise
            try:
                while True:
                    raw = await asyncio.wait_for(ws.recv(), timeout=60)
                    if isinstance(raw, bytes):
                        if self.watermark and not confirmed:
                            raise SpeechError(
                                "Watermark was not acknowledged before audio"
                            )
                        yield raw
                        continue
                    control = _control(raw)
                    if control.get("type") == "generating":
                        confirmed = control.get("watermark") == "active"
                        if self.watermark and not confirmed:
                            raise SpeechError(
                                "Server did not activate requested watermark"
                            )
                    if control.get("type") == "done":
                        done = True
                        return
            finally:
                if not done:
                    await self._clear(ws)

    async def _clear(self, ws: ClientConnection) -> None:
        try:
            async with asyncio.timeout(2):
                await _send(ws, type="clear")
                while True:
                    raw = await ws.recv()
                    if isinstance(raw, str) and _control(raw).get("type") == "cleared":
                        return
        except (OSError, ConnectionClosed, TimeoutError, SpeechError):
            await self._discard(ws)

    async def close(self) -> None:
        """Stop outstanding operations. A subsequent call opens a fresh session."""
        self._generation += 1
        # A caller may be paused on a yielded frame. New operations use a
        # fresh lock while already queued operations observe the old generation.
        self._lock = asyncio.Lock()
        opening, ws = self._opening, self._ws
        if opening:
            opening.cancel()
        if ws:
            await self._discard(ws)
        if opening:
            await asyncio.gather(opening, return_exceptions=True)
