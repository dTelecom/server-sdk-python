"""Typed results from the dTelecom Cloud API. Monetary amounts retain wire precision."""

from datetime import datetime
from typing import Generic, Literal, TypedDict, TypeVar

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, model_validator


class Result(BaseModel):
    model_config = ConfigDict(extra="allow", hide_input_in_errors=True)


class TokenGrants(TypedDict, total=False):
    can_publish: bool
    can_subscribe: bool
    can_publish_data: bool
    room_admin: bool


class ExtendedToken(Result):
    token: str = Field(repr=False)
    ws_url: str
    fallback_urls: list[str]
    expires_at: datetime = Field(
        validation_alias=AliasChoices("expires_at", "new_expires_at")
    )
    region: str = ""

    @model_validator(mode="before")
    @classmethod
    def legacy_urls(cls, data: dict) -> dict:
        if data.get("fallback_urls") is None:
            return {**data, "fallback_urls": [data["ws_url"]]}
        return data

    def client_fields(self) -> dict:
        return {
            "token": self.token,
            "wsUrl": self.ws_url,
            "fallbackUrls": self.fallback_urls,
        }


class ParticipantToken(ExtendedToken):
    session_id: str


class AdminToken(Result):
    token: str = Field(repr=False)
    api_urls: list[str]
    expires_at: datetime


class SessionCharge(Result):
    session_id: str
    service: str
    status: str
    room_name: str | None = None
    identity: str | None = None
    webrtc_session_id: str | None = None
    region: str | None = None
    created_at: datetime
    started_at: datetime | None = None
    ended_at: datetime | None = None
    characters: int | None = None
    charged_microcredits: str
    charged_usd: str
    final: bool
    covered_by_addon: bool


class SessionCharges(Result):
    sessions: list[SessionCharge]
    total_microcredits: str
    total_usd: str


class ExtendedSTTSession(Result):
    token: str = Field(repr=False)
    expires_at: datetime = Field(
        validation_alias=AliasChoices("expires_at", "new_expires_at")
    )

    @property
    def session_key(self) -> str:
        return self.token


class ExtendedTTSSession(ExtendedSTTSession):
    max_characters: int


class SpeechSession(ExtendedSTTSession):
    session_id: str
    server_url: str
    stream_url: str

    @model_validator(mode="before")
    @classmethod
    def legacy_url(cls, data: dict) -> dict:
        if not data.get("stream_url"):
            return {**data, "stream_url": data["server_url"].rstrip("/") + "/v1/stream"}
        return data


class TranscriptionSegment(Result):
    start: float
    end: float
    speaker: str | None = None
    text: str


class MediaInfo(Result):
    sample_count: int
    sample_rate: int
    channels: int
    duration_seconds: float


class SpeakerSegment(Result):
    start: float
    end: float
    speaker: str


class TranscriptionResult(Result):
    text: str
    language: str
    segments: list[TranscriptionSegment]
    media: MediaInfo
    speaker_segments: list[SpeakerSegment] | None = None
    speaker_labels: str | None = None
    timing_type: str


class WavResult(Result):
    characters: int
    sample_rate: int
    channels: int
    encoding: str
    samples: int
    bytes: int
    sha256: str
    watermark: bool


class Job(Result):
    id: str
    status: str
    error: str | None = None


class TranscriptionJob(Job):
    duration_seconds: float | None = None
    result: TranscriptionResult | None = None


class WavJob(Job):
    characters: int | None = None
    result: WavResult | None = None


class DetectedLanguage(Result):
    language: str
    confidence: float


class TranslationUsage(Result):
    characters: int
    output_tokens: int | None = None


class TranslationResult(Result):
    translated_text: str
    source: str
    target: str
    detected_language: DetectedLanguage | None = None
    usage: TranslationUsage


class VisionResult(Result):
    request_id: str
    answer: str
    model: str
    generated_tokens: int
    prompt_tokens: int
    finish_reason: str
    output_token_limit_reached: bool
    usage: dict[str, int]


class ModerationEvidence(Result):
    model: str
    yes_probability: float
    calibrated: bool
    score_type: str


class ImageScreening(Result):
    model: str
    native_scores: dict[str, float]
    calibrated: bool


class ModerationResult(Result):
    policy: str
    policy_version: str
    evaluated_categories: list[str]
    decision: Literal["pass", "flag"]
    evidence: ModerationEvidence
    image_screening: ImageScreening | None = None
    transcript: str | None = None
    language: str | None = None
    usage: dict[str, int]


T = TypeVar("T")


class InferenceRequest(Result, Generic[T]):
    id: str
    kind: str
    status: Literal["running", "completed", "failed"]
    charged_microcredits: str
    result: T | None = None
    error: str | None = None


class Translation(InferenceRequest[TranslationResult]):
    kind: Literal["translation"]


class VisionSnapshot(InferenceRequest[VisionResult]):
    kind: Literal["vision"]


class Moderation(InferenceRequest[ModerationResult]):
    kind: Literal["moderation-audio", "moderation-video"]


class ModerationStreamTicket(Result):
    token: str = Field(repr=False)
    websocket_url: str
    expires_at: datetime
    protocol: str
    max_inflight: int
    audio_format: str
    sample_rate: int
    channels: int
    max_audio_seconds: int
