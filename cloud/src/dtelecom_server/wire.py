"""Public room and webhook messages backed by the dTelecom fork descriptor pool."""

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ._typing.livekit_models_pb2 import (
        ParticipantInfo,
        ParticipantPermission,
        Room,
        TrackInfo,
    )
    from ._typing.livekit_room_pb2 import ListParticipantsResponse
    from ._typing.livekit_webhook_pb2 import WebhookEvent
else:
    from .protocol import message_type

    Room = message_type("Room")
    ParticipantInfo = message_type("ParticipantInfo")
    ParticipantPermission = message_type("ParticipantPermission")
    TrackInfo = message_type("TrackInfo")
    WebhookEvent = message_type("WebhookEvent")
    ListParticipantsResponse = message_type("ListParticipantsResponse")


__all__ = [
    "ListParticipantsResponse",
    "ParticipantInfo",
    "ParticipantPermission",
    "Room",
    "TrackInfo",
    "WebhookEvent",
]
