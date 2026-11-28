"""Async client for dTelecom Cloud."""

import os
from datetime import datetime
from typing import Self

import httpx

from .http import CloudHTTP, duration_to_minutes, id_segment, idempotency, provided
from .models import (
    AdminToken,
    ExtendedToken,
    ParticipantToken,
    SessionCharge,
    SessionCharges,
    TokenGrants,
    Translation,
)
from .services import (
    ModerationService,
    STTService,
    TranscriptionsService,
    TTSService,
    VisionService,
    WavService,
)


class CloudClient:
    def __init__(
        self,
        api_key: str | None = None,
        api_secret: str | None = None,
        base_url: str | None = None,
        *,
        http_client: httpx.AsyncClient | None = None,
    ):
        key = api_key or os.getenv("DTELECOM_API_KEY")
        secret = api_secret or os.getenv("DTELECOM_API_SECRET")
        origin = base_url or os.getenv("DTELECOM_CLOUD_URL")
        if not key or not secret or not origin:
            raise ValueError(
                "set DTELECOM_API_KEY, DTELECOM_API_SECRET and DTELECOM_CLOUD_URL"
            )
        self._owned = http_client is None
        self.http = CloudHTTP(
            http_client if http_client is not None else httpx.AsyncClient(timeout=30),
            origin,
            key,
            secret,
        )
        self.stt = STTService(self.http)
        self.tts = TTSService(self.http)
        self.wav = WavService(self.http)
        self.transcriptions = TranscriptionsService(self.http)
        self.vision = VisionService(self.http)
        self.moderation = ModerationService(self.http)

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *args) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        if self._owned:
            await self.http.client.aclose()

    async def create_token(
        self,
        room: str,
        identity: str,
        *,
        name: str | None = None,
        metadata: str | None = None,
        ttl: str | float = "6h",
        client_ip: str | None = None,
        webhook_urls: list[str] | None = None,
        grants: TokenGrants | None = None,
    ) -> ParticipantToken:
        body = provided(
            room_name=room,
            identity=identity,
            name=name,
            metadata=metadata,
            duration_minutes=duration_to_minutes(ttl),
            client_ip=client_ip,
            webhook_urls=webhook_urls,
            grants=grants,
        )
        return ParticipantToken.model_validate(
            await self.http.json("POST", "/v1/webrtc/token", json=body)
        )

    async def extend_token(
        self, session_id: str, additional: str | float
    ) -> ExtendedToken:
        body = {
            "session_id": session_id,
            "additional_minutes": duration_to_minutes(additional),
        }
        return ExtendedToken.model_validate(
            await self.http.json("POST", "/v1/webrtc/token/extend", json=body)
        )

    async def admin_token(self, room: str) -> AdminToken:
        data = await self.http.json(
            "POST", "/v1/webrtc/admin-token", json={"room_name": room}
        )
        return AdminToken.model_validate(
            {**data, "api_urls": data.get("api_urls") or []}
        )

    async def get_session(self, session_id: str) -> SessionCharge:
        return SessionCharge.model_validate(
            await self.http.json("GET", f"/v1/sessions/{id_segment(session_id)}")
        )

    async def list_sessions(
        self, room: str, *, since: datetime | None = None, limit: int | None = None
    ) -> SessionCharges:
        if since is not None and since.utcoffset() is None:
            raise ValueError("since must include a timezone")
        params = provided(
            room=room, since=since.isoformat() if since else None, limit=limit
        )
        data = await self.http.json("GET", "/v1/sessions", params=params)
        return SessionCharges.model_validate(
            {**data, "sessions": data.get("sessions") or []}
        )

    def room_service(self) -> "RoomServiceClient":
        from .room import RoomServiceClient

        return RoomServiceClient(self)

    async def translate(
        self, q: str, target: str, *, idempotency_key: str, source: str | None = None
    ) -> Translation:
        data = await self.http.json(
            "POST",
            "/v1/translation",
            json=provided(q=q, target=target, source=source),
            headers=idempotency(idempotency_key),
        )
        return Translation.model_validate(data)

    async def get_translation(self, request_id: str) -> Translation:
        return Translation.model_validate(
            await self.http.json(
                "GET", f"/v1/translation/requests/{id_segment(request_id)}"
            )
        )


from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .room import RoomServiceClient
