"""Room administration using the dTelecom fork's Twirp JSON schema."""

import asyncio
import base64
from collections import OrderedDict
from datetime import UTC, datetime
from enum import IntEnum
from typing import TYPE_CHECKING

import httpx
from google.protobuf.json_format import MessageToDict, ParseDict
from google.protobuf.message import Message

from .models import AdminToken
from .wire import (
    ListParticipantsResponse,
    ParticipantInfo,
    ParticipantPermission,
    Room,
    TrackInfo,
)

if TYPE_CHECKING:
    from .client import CloudClient


class DataPacketKind(IntEnum):
    RELIABLE = 0
    LOSSY = 1


class NodeApiError(Exception):
    def __init__(
        self,
        api_url: str,
        message: str,
        status: int | None = None,
        code: str | None = None,
    ):
        super().__init__(f"{api_url}: {message}")
        self.api_url = api_url
        self.status = status
        self.code = code


class RoomNotLiveError(Exception):
    """No joined participants reside in the room."""


class RoomServiceClient:
    def __init__(self, cloud: "CloudClient"):
        self._cloud = cloud
        self._admin: OrderedDict[str, AdminToken] = OrderedDict()

    async def _nodes(self, room: str, *, allow_empty: bool = False) -> AdminToken:
        grant = self._admin.get(room)
        if (
            grant is None
            or (grant.expires_at - datetime.now(UTC)).total_seconds() <= 60
        ):
            grant = await self._cloud.admin_token(room)
            if grant.api_urls:
                self._admin[room] = grant
                self._admin.move_to_end(room)
                if len(self._admin) > 128:
                    self._admin.popitem(last=False)
            else:
                self._admin.pop(room, None)
        if not grant.api_urls and not allow_empty:
            raise RoomNotLiveError(f"room {room!r} has no joined participants")
        return grant

    async def _call(
        self, node: str, grant: AdminToken, method: str, body: dict
    ) -> dict:
        url = f"{node.rstrip('/')}/twirp/livekit.RoomService/{method}"
        try:
            response = await self._cloud.http.client.post(
                url,
                headers={"Authorization": f"Bearer {grant.token}"},
                json=body,
                follow_redirects=False,
            )
        except httpx.RequestError as exc:
            raise NodeApiError(node, str(exc)) from exc
        if not response.is_success:
            try:
                error = response.json()
            except ValueError:
                error = {}
            if not isinstance(error, dict):
                error = {}
            raise NodeApiError(
                node,
                error.get("msg", response.reason_phrase),
                response.status_code,
                error.get("code"),
            )
        return response.json() if response.content else {}

    async def _any_node(self, grant: AdminToken, method: str, body: dict) -> dict:
        first_error = None
        for url in grant.api_urls:
            try:
                return await self._call(url, grant, method, body)
            except NodeApiError as exc:
                if exc.status is not None and 400 <= exc.status < 500:
                    raise
                if first_error is None:
                    first_error = exc
        assert first_error is not None
        raise first_error

    async def _rosters(
        self, grant: AdminToken, room: str
    ) -> list[tuple[str, list[ParticipantInfo]]]:
        async def roster(url):
            data = await self._call(url, grant, "ListParticipants", {"room": room})
            response = ParseDict(
                data,
                ListParticipantsResponse(),
                ignore_unknown_fields=True,
            )
            return url, list(response.participants)

        responses = await asyncio.gather(
            *(roster(url) for url in grant.api_urls), return_exceptions=True
        )
        successful = []
        failures = []
        for result in responses:
            if isinstance(result, NodeApiError):
                failures.append(result)
            elif isinstance(result, BaseException):
                raise result
            else:
                successful.append(result)
        if failures and not successful:
            raise failures[0]
        return successful

    async def delete_room(self, room: str) -> None:
        grant = await self._nodes(room, allow_empty=True)
        if grant.api_urls:
            await self._any_node(grant, "DeleteRoom", {"room": room})
            self._admin.pop(room, None)

    @staticmethod
    def _distinct_participants(
        rosters: list[tuple[str, list[ParticipantInfo]]],
    ) -> list[ParticipantInfo]:
        # A joined node stores each local participant and a relayed copy of peers on other nodes.
        participants: dict[str, ParticipantInfo] = {}
        for _, roster in rosters:
            for peer in roster:
                key = peer.sid or peer.identity
                previous = participants.get(key)
                if previous is None or (previous.relayed and not peer.relayed):
                    participants[key] = peer
        return list(participants.values())

    async def list_participants(self, room: str) -> list[ParticipantInfo]:
        grant = await self._nodes(room, allow_empty=True)
        return self._distinct_participants(await self._rosters(grant, room))

    async def _locate_participant(
        self, room: str, identity: str
    ) -> tuple[AdminToken, str, list[tuple[str, list[ParticipantInfo]]]]:
        cached = self._admin.get(room)
        grant = await self._nodes(room)
        for attempt in range(2):
            rosters = await self._rosters(grant, room)
            matches = [
                (peer, node)
                for node, participants in rosters
                for peer in participants
                if peer.identity == identity
            ]
            owners = [(peer, node) for peer, node in matches if not peer.relayed]
            if owners:
                newest = max(owners, key=lambda pair: pair[0].joined_at)
                return grant, newest[1], rosters
            if attempt == 0 and (cached is grant or matches):
                # A cached grant can predate a node move. Only repeat discovery, never a mutation.
                self._admin.pop(room, None)
                grant = await self._nodes(room)
                continue
            if matches or len(rosters) != len(grant.api_urls):
                raise NodeApiError(
                    grant.api_urls[0],
                    "participant owner is unavailable",
                    503,
                    "unavailable",
                )
            raise NodeApiError(
                grant.api_urls[0], "participant not found", 404, "not_found"
            )
        raise AssertionError("unreachable participant lookup")

    async def update_room_metadata(self, room: str, metadata: str) -> Room:
        data = await self._any_node(
            await self._nodes(room),
            "UpdateRoomMetadata",
            {"room": room, "metadata": metadata},
        )
        return ParseDict(data, Room(), ignore_unknown_fields=True)

    async def _participant_call(
        self, method: str, room: str, identity: str, **fields
    ) -> dict:
        grant, url, _ = await self._locate_participant(room, identity)
        return await self._call(
            url, grant, method, {"room": room, "identity": identity, **fields}
        )

    async def get_participant(self, room: str, identity: str) -> ParticipantInfo:
        data = await self._participant_call("GetParticipant", room, identity)
        return ParseDict(data, ParticipantInfo(), ignore_unknown_fields=True)

    async def remove_participant(self, room: str, identity: str) -> None:
        await self._participant_call("RemoveParticipant", room, identity)

    async def mute_published_track(
        self, room: str, identity: str, track_sid: str, muted: bool
    ) -> TrackInfo:
        data = await self._participant_call(
            "MutePublishedTrack", room, identity, trackSid=track_sid, muted=muted
        )
        return ParseDict(data["track"], TrackInfo(), ignore_unknown_fields=True)

    async def update_participant(
        self,
        room: str,
        identity: str,
        *,
        metadata: str | None = None,
        name: str | None = None,
        permission: ParticipantPermission | dict | None = None,
    ) -> ParticipantInfo:
        fields: dict = {}
        if metadata is not None:
            fields["metadata"] = metadata
        if name is not None:
            fields["name"] = name
        if permission is not None:
            fields["permission"] = (
                MessageToDict(permission)
                if isinstance(permission, Message)
                else permission
            )
        data = await self._participant_call(
            "UpdateParticipant", room, identity, **fields
        )
        return ParseDict(data, ParticipantInfo(), ignore_unknown_fields=True)

    async def update_subscriptions(
        self, room: str, identity: str, track_sids: list[str], subscribe: bool
    ) -> None:
        grant, subscriber, rosters = await self._locate_participant(room, identity)
        owners = {
            track.sid: participant.sid
            for participant in self._distinct_participants(rosters)
            for track in participant.tracks
        }
        groups: dict[str, list[str]] = {}
        for track_sid in track_sids:
            if track_sid not in owners:
                raise ValueError(f"track {track_sid} is not published in room {room!r}")
            groups.setdefault(owners[track_sid], []).append(track_sid)
        body = {
            "room": room,
            "identity": identity,
            "subscribe": subscribe,
            "participantTracks": [
                {"participantSid": sid, "trackSids": tracks}
                for sid, tracks in groups.items()
            ],
        }
        await self._call(subscriber, grant, "UpdateSubscriptions", body)

    async def send_data(
        self,
        room: str,
        data: bytes,
        kind: DataPacketKind = DataPacketKind.RELIABLE,
        *,
        destination_sids: list[str] | None = None,
        topic: str | None = None,
    ) -> None:
        body = {
            "room": room,
            "data": base64.b64encode(data).decode(),
            "kind": DataPacketKind(kind).name,
            "destinationSids": destination_sids or [],
        }
        if topic is not None:
            body["topic"] = topic
        await self._any_node(await self._nodes(room), "SendData", body)
