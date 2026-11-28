"""Room data messages encoded using the dTelecom wire schema."""

from collections.abc import Iterable

from dtelecom_server.protocol import message_type

DataPacket = message_type("DataPacket")


def encode_data_packet(
    participant_sid: str,
    payload: bytes,
    *,
    reliable: bool = True,
    destination_sids: Iterable[str] = (),
    topic: str | None = None,
) -> bytes:
    packet = DataPacket(kind=0 if reliable else 1)
    packet.user.participant_sid = participant_sid
    packet.user.payload = payload
    packet.user.destination_sids.extend(destination_sids)
    if topic is not None:
        packet.user.topic = topic
    return packet.SerializeToString()


def decode_data_packet(data: bytes):
    return DataPacket.FromString(data)


def create_text_message(
    participant_sid: str,
    text: str,
    *,
    destination_sids: Iterable[str] = (),
    topic: str | None = None,
) -> bytes:
    return encode_data_packet(
        participant_sid, text.encode(), destination_sids=destination_sids, topic=topic
    )
