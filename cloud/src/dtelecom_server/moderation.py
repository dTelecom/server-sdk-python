"""Ticket-authenticated moderation WebSocket."""

import asyncio
import json
from typing import Self

from websockets.asyncio.client import ClientConnection, connect

from .http import CloudApiError, idempotency
from .models import Moderation, ModerationStreamTicket


class ModerationStream:
    def __init__(self, socket: ClientConnection):
        self._socket = socket
        self._busy = False

    @classmethod
    async def connect(cls, ticket: ModerationStreamTicket) -> Self:
        socket = await connect(ticket.websocket_url, open_timeout=10)
        try:
            async with asyncio.timeout(10):
                await socket.send(json.dumps({"type": "auth", "token": ticket.token}))
                response = json.loads(await socket.recv())
                if (
                    response.get("type") != "ready"
                    or response.get("protocol") != "dtelecom.moderation.v1"
                ):
                    raise RuntimeError("moderation service refused the handshake")
        except BaseException:
            await socket.close()
            raise
        return cls(socket)

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *args) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await self._socket.close()

    async def send_audio(
        self, idempotency_key: str, pcm: bytes, language: str = "en"
    ) -> Moderation:
        if not pcm or len(pcm) > 960_000 or len(pcm) % 2:
            raise ValueError("expected at most 30 seconds of PCM16 mono at 16 kHz")
        return await self._send(idempotency_key, pcm, kind="audio", language=language)

    async def send_video_frame(self, idempotency_key: str, image: bytes) -> Moderation:
        if not image or len(image) > 6 * 1024 * 1024:
            raise ValueError("expected a nonempty image up to 6 MiB")
        return await self._send(idempotency_key, image, kind="video")

    async def _send(self, key: str, data: bytes, **fields: str) -> Moderation:
        idempotency(key)
        if self._busy:
            raise RuntimeError("await the previous moderation result first")
        self._busy = True
        try:
            async with asyncio.timeout(35):
                await self._socket.send(json.dumps({"id": key, **fields}))
                await self._socket.send(data)
                response = json.loads(await self._socket.recv())
                if response.get("id") != key or response.get("type") not in (
                    "result",
                    "error",
                ):
                    raise RuntimeError("unexpected moderation response")
                if response["type"] == "error":
                    raise CloudApiError(
                        response.get("http_status", 503),
                        response.get("error", "moderation_failed"),
                        request_id=key,
                    )
                return Moderation.model_validate(response["request"])
        except CloudApiError:
            raise
        except BaseException:
            await self.aclose()
            raise
        finally:
            self._busy = False
