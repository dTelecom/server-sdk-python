"""Room wire types and enums from dTelecom's forked protocol."""

from enum import IntEnum

from dtelecom_server.protocol import message_type

RoomInfo = message_type("Room")
ParticipantInfo = message_type("ParticipantInfo")
TrackInfo = message_type("TrackInfo")
DataPacket = message_type("DataPacket")
UserPacket = message_type("UserPacket")
ICEServer = message_type("ICEServer")
SpeakerInfo = message_type("SpeakerInfo")


class TrackType(IntEnum):
    AUDIO = 0
    VIDEO = 1
    DATA = 2


class TrackSource(IntEnum):
    UNKNOWN = 0
    CAMERA = 1
    MICROPHONE = 2
    SCREEN_SHARE = 3
    SCREEN_SHARE_AUDIO = 4


class DataPacketKind(IntEnum):
    RELIABLE = 0
    LOSSY = 1


class ParticipantState(IntEnum):
    JOINING = 0
    JOINED = 1
    ACTIVE = 2
    DISCONNECTED = 3


class ConnectionQuality(IntEnum):
    POOR = 0
    GOOD = 1
    EXCELLENT = 2


class DisconnectReason(IntEnum):
    UNKNOWN_REASON = 0
    CLIENT_INITIATED = 1
    DUPLICATE_IDENTITY = 2
    SERVER_SHUTDOWN = 3
    PARTICIPANT_REMOVED = 4
    ROOM_DELETED = 5
    STATE_MISMATCH = 6
    JOIN_FAILURE = 7
