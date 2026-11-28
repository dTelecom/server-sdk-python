"""Cloud speech sessions, file jobs, translation, vision and moderation."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import BinaryIO, Literal
from urllib.parse import urljoin, urlsplit, urlunsplit

import httpx

from .http import (
    CloudHTTP,
    check_response,
    duration_to_minutes,
    id_segment,
    idempotency,
    provided,
)
from .models import (
    ExtendedSTTSession,
    ExtendedTTSSession,
    Moderation,
    ModerationStreamTicket,
    SpeechSession,
    TranscriptionJob,
    VisionSnapshot,
    WavJob,
)
from .moderation import ModerationStream

MediaInput = bytes | BinaryIO


class Service:
    def __init__(self, http: CloudHTTP):
        self.http = http


class STTService(Service):
    async def create_session(
        self,
        duration: str | float,
        *,
        language: str | None = None,
        webrtc_session_id: str | None = None,
    ) -> SpeechSession:
        body = provided(
            duration_minutes=duration_to_minutes(duration),
            language=language,
            webrtc_session_id=webrtc_session_id,
        )
        return SpeechSession.model_validate(
            await self.http.json("POST", "/v1/stt/session", json=body)
        )

    async def extend(
        self, session_id: str, additional: str | float
    ) -> ExtendedSTTSession:
        body = {
            "session_id": session_id,
            "additional_minutes": duration_to_minutes(additional),
        }
        return ExtendedSTTSession.model_validate(
            await self.http.json("POST", "/v1/stt/session/extend", json=body)
        )

    extend_session = extend


class TTSService(Service):
    async def create_session(
        self,
        max_characters: int,
        *,
        language: str | None = None,
        voice: str | None = None,
        webrtc_session_id: str | None = None,
    ) -> SpeechSession:
        body = provided(
            max_characters=max_characters,
            language=language,
            voice=voice,
            webrtc_session_id=webrtc_session_id,
        )
        return SpeechSession.model_validate(
            await self.http.json("POST", "/v1/tts/session", json=body)
        )

    async def extend(
        self, session_id: str, additional_characters: int
    ) -> ExtendedTTSSession:
        body = {
            "session_id": session_id,
            "additional_characters": additional_characters,
        }
        return ExtendedTTSSession.model_validate(
            await self.http.json("POST", "/v1/tts/session/extend", json=body)
        )

    extend_session = extend


class TranscriptionsService(Service):
    path = "/v1/transcriptions/jobs"

    async def create(
        self,
        file: MediaInput,
        *,
        idempotency_key: str,
        filename: str = "audio.media",
        language: str | None = None,
        diarize: bool | None = None,
    ) -> TranscriptionJob:
        fields = provided(
            language=language,
            diarize=str(diarize).lower() if diarize is not None else None,
        )
        data = await self.http.json(
            "POST",
            self.path,
            data=fields,
            files={"file": (filename, file)},
            headers=idempotency(idempotency_key, file=True),
        )
        return TranscriptionJob.model_validate(data)

    async def get(self, job_id: str) -> TranscriptionJob:
        return TranscriptionJob.model_validate(
            await self.http.json("GET", f"{self.path}/{id_segment(job_id)}")
        )

    async def delete(self, job_id: str) -> TranscriptionJob:
        return TranscriptionJob.model_validate(
            await self.http.json("DELETE", f"{self.path}/{id_segment(job_id)}")
        )


class WavService(Service):
    path = "/v1/tts/jobs"

    async def create(
        self,
        text: str,
        *,
        idempotency_key: str,
        voice: str | None = None,
        language: str | None = None,
        speed: float | None = None,
        input_format: Literal["text", "ssml"] | None = None,
        dictionary: dict[str, dict[str, str]] | None = None,
        watermark: bool | None = None,
    ) -> WavJob:
        fields = provided(
            text=text,
            voice=voice,
            language=language,
            speed=speed,
            input_format=input_format,
            dictionary=dictionary,
            watermark=watermark,
        )
        data = await self.http.json(
            "POST",
            self.path,
            json=fields,
            headers=idempotency(idempotency_key, file=True),
        )
        return WavJob.model_validate(data)

    async def get(self, job_id: str) -> WavJob:
        return WavJob.model_validate(
            await self.http.json("GET", f"{self.path}/{id_segment(job_id)}")
        )

    async def delete(self, job_id: str) -> WavJob:
        return WavJob.model_validate(
            await self.http.json("DELETE", f"{self.path}/{id_segment(job_id)}")
        )

    @asynccontextmanager
    async def download(self, job_id: str) -> AsyncIterator[httpx.Response]:
        """Use async with and consume response.aiter_bytes() or await response.aread()."""
        url = self.http.base_url + f"{self.path}/{id_segment(job_id)}/audio"
        async with self.http.client.stream(
            "GET", url, headers=self.http.headers(), follow_redirects=False
        ) as response:
            if not response.is_success:
                await response.aread()
                check_response(response)
            yield response


class VisionService(Service):
    async def snapshot(
        self,
        image: MediaInput,
        *,
        idempotency_key: str,
        question: str | None = None,
        source: Literal["camera", "screen"] | None = None,
        webrtc_session_id: str | None = None,
    ) -> VisionSnapshot:
        data = await self.http.json(
            "POST",
            "/v1/vision/snapshot",
            files={"image": ("image.media", image)},
            data=provided(
                question=question, source=source, session_id=webrtc_session_id
            ),
            headers=idempotency(idempotency_key),
        )
        return VisionSnapshot.model_validate(data)

    async def get(self, request_id: str) -> VisionSnapshot:
        return VisionSnapshot.model_validate(
            await self.http.json("GET", f"/v1/vision/requests/{id_segment(request_id)}")
        )


class ModerationService(Service):
    async def audio(
        self,
        audio: MediaInput,
        *,
        idempotency_key: str,
        language: str | None = None,
        webrtc_session_id: str | None = None,
    ) -> Moderation:
        data = await self.http.json(
            "POST",
            "/v1/moderation/audio",
            files={"audio": ("media.bin", audio)},
            data=provided(session_id=webrtc_session_id, language=language),
            headers=idempotency(idempotency_key),
        )
        return Moderation.model_validate(data)

    async def video_frame(
        self,
        image: MediaInput,
        *,
        idempotency_key: str,
        webrtc_session_id: str | None = None,
    ) -> Moderation:
        data = await self.http.json(
            "POST",
            "/v1/moderation/video-frame",
            files={"image": ("media.bin", image)},
            data=provided(session_id=webrtc_session_id),
            headers=idempotency(idempotency_key),
        )
        return Moderation.model_validate(data)

    async def get(self, request_id: str) -> Moderation:
        return Moderation.model_validate(
            await self.http.json(
                "GET", f"/v1/moderation/requests/{id_segment(request_id)}"
            )
        )

    async def stream_ticket(self) -> ModerationStreamTicket:
        data = await self.http.json("POST", "/v1/moderation/streams")
        path = urlsplit(data.pop("websocket_path"))
        if path.netloc or path.scheme:
            raise ValueError("expected a same-origin moderation WebSocket path")
        url = urlsplit(urljoin(self.http.base_url, path.geturl()))
        data["websocket_url"] = urlunsplit(
            url._replace(scheme="wss" if url.scheme == "https" else "ws")
        )
        return ModerationStreamTicket.model_validate(data)

    async def stream(self) -> ModerationStream:
        return await ModerationStream.connect(await self.stream_ticket())
