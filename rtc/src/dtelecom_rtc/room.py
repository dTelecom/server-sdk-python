"""A server-side audio participant on the dTelecom room protocol."""

import asyncio
import logging
from collections.abc import Iterable
from dataclasses import dataclass, field

from pyee.asyncio import AsyncIOEventEmitter

log = logging.getLogger("dtelecom_rtc")

from .audio import AudioSource, RemoteAudioTrack, SourceTrack
from .data import encode_data_packet
from .transport import Session, SessionEnded, TransportError, ranked_urls


@dataclass
class Publication(AsyncIOEventEmitter):
    sid: str
    name: str
    muted: bool = False
    source: int = 0
    track: RemoteAudioTrack | None = None
    kind: int = 0
    mime_type: str = ""
    mid: str = ""

    def __post_init__(self):
        super().__init__()


@dataclass
class Participant(AsyncIOEventEmitter):
    sid: str
    identity: str
    name: str = ""
    metadata: str = ""
    publications: dict[str, Publication] = field(default_factory=dict)
    state: int = 0
    permissions: object | None = None

    def __post_init__(self):
        super().__init__()

    @property
    def audio_tracks(self):
        return {
            sid: pub.track
            for sid, pub in self.publications.items()
            if isinstance(pub, Publication) and pub.track is not None
        }

    def update_info(self, info):
        previous = self.metadata
        self.sid, self.identity = info.sid, info.identity
        self.name, self.metadata, self.state = info.name, info.metadata, info.state
        if info.HasField("permission"):
            self.permissions = info.permission
        if self.metadata != previous:
            self.emit("metadata_changed", self.metadata)


@dataclass
class LocalPublication:
    sid: str
    name: str
    source: AudioSource
    disable_dtx: bool
    track_source: int = 2
    _transceiver: object | None = field(default=None, repr=False)
    _restoring: asyncio.Event | None = field(default=None, repr=False, compare=False)


class Room(AsyncIOEventEmitter):
    def __init__(self):
        super().__init__()
        self.state = "disconnected"
        self.sid = ""
        self.name = ""
        self.metadata = ""
        self.local_participant: Participant | None = None
        self.remote_participants: dict[str, Participant] = {}
        self.local_publications: list[LocalPublication] = []
        self.active_speakers: list[Participant] = []
        self.connected_url = ""
        self._session: Session | None = None
        self._runner = None
        self._connecting = None
        self._pending = {}
        self._token = ""
        self._urls = ()
        self._auto_subscribe = True
        self._force_tls = False
        self._timeout = 15.0
        self._closing = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        await self.disconnect()

    def _joined(self, join):
        self.sid, self.name = join.room.sid, join.room.name
        self.metadata = join.room.metadata
        local = join.participant
        if self.local_participant is None:
            self.local_participant = Participant(local.sid, local.identity)
        self.local_participant.update_info(local)
        for info in join.other_participants:
            self._participant(info)

    def _participant(self, info):
        if self.local_participant and info.sid == self.local_participant.sid:
            self.local_participant.update_info(info)
            return
        participant = self.remote_participants.get(info.sid)
        if info.state == 3:
            if participant:
                self._remove(participant)
            return
        if participant is None:
            # A cross-node rejoin can replace the SID while preserving identity.
            previous = self.participant_by_identity(info.identity)
            if previous and previous is not self.local_participant:
                self._remove(previous)
            participant = Participant(info.sid, info.identity)
            self.remote_participants[info.sid] = participant
            self.emit("participant_connected", participant)
        participant.update_info(info)
        latest = {track.sid for track in info.tracks}
        for sid in tuple(participant.publications):
            if sid not in latest:
                self._unpublished(participant, sid)
        for track in info.tracks:
            pub = participant.publications.get(track.sid)
            if pub is None:
                pub = Publication(
                    track.sid,
                    track.name,
                    track.muted,
                    track.source,
                    kind=track.type,
                    mime_type=track.mime_type,
                    mid=track.mid,
                )
                participant.publications[track.sid] = pub
                participant.emit("track_published", pub)
                self.emit("track_published", pub, participant)
            pub.mime_type, pub.mid = track.mime_type, track.mid
            if pub.muted != track.muted:
                pub.emit("muted" if track.muted else "unmuted")
            pub.name, pub.muted, pub.source = track.name, track.muted, track.source
            media = self._pending.pop((info.sid, track.sid), None)
            if media:
                self._inbound_track(media, info.sid, track.sid)

    def _inbound_track(self, media, participant_sid, track_sid):
        participant = self.remote_participants.get(participant_sid)
        publication = participant.publications.get(track_sid) if participant else None
        if not publication:
            self._pending[participant_sid, track_sid] = media
            return
        if publication.track:
            old, publication.track = publication.track, None
            old.stop()
            participant.emit("track_unsubscribed", old, publication)
            self.emit("track_unsubscribed", old, publication, participant)
        track = RemoteAudioTrack(media)
        publication.track = track
        participant.emit("track_subscribed", track, publication)
        self.emit("track_subscribed", track, publication, participant)

        @media.on("ended")
        def ended():
            if publication.track is track:
                publication.track = None
                participant.emit("track_unsubscribed", track, publication)
                self.emit("track_unsubscribed", track, publication, participant)

    def _unpublished(self, participant, sid):
        pub = participant.publications.pop(sid)
        if pub.track:
            track, pub.track = pub.track, None
            track.stop()
            participant.emit("track_unsubscribed", track, pub)
            self.emit("track_unsubscribed", track, pub, participant)
        participant.emit("track_unpublished", pub)
        self.emit("track_unpublished", pub, participant)

    def _remove(self, participant):
        self.remote_participants.pop(participant.sid, None)
        for sid in tuple(participant.publications):
            self._unpublished(participant, sid)
        self.emit("participant_disconnected", participant)

    def _clear_peers(self):
        for participant in tuple(self.remote_participants.values()):
            self._remove(participant)
        self._pending.clear()
        self.active_speakers.clear()

    def _signal(self, response, kind):
        if kind == "update":
            for info in response.update.participants:
                self._participant(info)
        elif kind == "refresh_token":
            self.update_connection_token(response.refresh_token)
        elif kind == "room_update":
            self.metadata = response.room_update.room.metadata
            self.emit("room_metadata_changed", self.metadata)
        elif kind == "speakers_changed":
            active = {p.sid: p for p in self.active_speakers}
            for speaker in response.speakers_changed.speakers:
                p = self.participant_by_sid(speaker.sid)
                if speaker.active and p:
                    active[speaker.sid] = p
                else:
                    active.pop(speaker.sid, None)
            self.active_speakers = list(active.values())
            self.emit("active_speakers_changed", self.active_speakers)
        elif kind == "track_unpublished":
            for pub in self.local_publications[:]:
                if pub.sid == response.track_unpublished.track_sid:
                    self.local_publications.remove(pub)

    def _data(self, packet):
        if packet.WhichOneof("value") == "user":
            user = packet.user
            self.emit(
                "data_received",
                user.payload,
                self.participant_by_sid(user.participant_sid),
                "lossy" if packet.kind else "reliable",
                user.topic,
            )

    @property
    def is_connected(self) -> bool:
        return self.state == "connected"

    def participant_by_sid(self, sid):
        if self.local_participant and self.local_participant.sid == sid:
            return self.local_participant
        return self.remote_participants.get(sid)

    def participant_by_identity(self, identity):
        if self.local_participant and self.local_participant.identity == identity:
            return self.local_participant
        return next(
            (p for p in self.remote_participants.values() if p.identity == identity),
            None,
        )

    async def connect(
        self,
        url: str,
        token: str,
        *,
        fallback_urls: Iterable[str] = (),
        auto_subscribe: bool = True,
        force_turn_tls: bool = False,
        timeout: float = 15,
    ):
        if self.state != "disconnected":
            raise RuntimeError("Room is already connecting or connected")
        if not token or timeout <= 0:
            raise ValueError("A grant and positive timeout are required")
        self._urls = ranked_urls(url, fallback_urls)
        self._auto_subscribe, self._force_tls = auto_subscribe, force_turn_tls
        self._token, self._timeout = token, timeout
        self._closing = False
        self.state = "connecting"
        self._connecting = asyncio.current_task()
        try:
            await self._join()
            self.state = "connected"
            self._runner = asyncio.create_task(self._watch())
            log.info("Joined the room")
            self.emit("connected")
        except BaseException:
            self.state = "disconnected"
            self._clear_peers()
            self.local_participant = None
            self._token = ""
            raise
        finally:
            self._connecting = None

    async def _join(self):
        last = None
        attempted = set()
        url = self.connected_url if self.connected_url in self._urls else self._urls[0]
        while url:
            attempted.add(url)
            if self._closing:
                raise SessionEnded("Join cancelled")
            self._session = session = Session(self, self._timeout)
            accepted = False
            try:
                await session.open(
                    url, self._token, self._auto_subscribe, self._force_tls
                )
                for publication in tuple(self.local_publications):
                    if publication in self.local_publications:
                        await self._restore_publication(session, publication)
                self.connected_url = url
                accepted = True
                return
            except (TransportError, TimeoutError, OSError) as error:
                last = error
            finally:
                if not accepted:
                    await session.close()
                    self._clear_peers()
            url = next((u for u in self._urls if u not in attempted), None)
        raise TransportError("Could not join any ranked node") from last

    async def _restore_publication(self, session, publication):
        complete = asyncio.Event()
        publication._restoring = complete
        try:
            info, transceiver = await session.publish(
                SourceTrack(publication.source),
                publication.name,
                publication.disable_dtx,
                publication.track_source,
            )
            if publication not in self.local_publications:
                # The application unpublished while the server was answering.
                await transceiver.stop()
                await session.negotiate()
                return
            publication._transceiver, publication.sid = transceiver, info.sid
            self.local_participant.publications[info.sid] = publication
            self.local_participant.emit("track_published", publication)
        finally:
            publication._restoring = None
            complete.set()

    async def _watch(self):
        try:
            while self._session:
                session = self._session
                await session.ended.wait()
                reason = session.failure or SessionEnded("Disconnected")
                if self._closing or isinstance(reason, SessionEnded):
                    await session.close()
                    break
                self.state = "reconnecting"
                self.emit("reconnecting")
                log.info("Room transport reconnecting")
                if self.local_participant:
                    self.local_participant.publications.clear()
                for publication in self.local_publications:
                    publication.source.clear_queue()
                await session.close()
                self._clear_peers()
                await self._join()
                self.state = "connected"
                log.info("Room transport reconnected")
                self.emit("reconnected")
        except (TransportError, SessionEnded) as error:
            reason = error
        if not self._closing:
            self._reset()
            self.emit("disconnected", str(reason))

    def _reset(self):
        self._clear_peers()
        self.local_participant = None
        for publication in self.local_publications:
            publication.source.clear_queue()
        self.local_publications.clear()
        self._session = None
        self._token = ""
        self.connected_url = ""
        self.state = "disconnected"

    def update_connection_token(
        self, token: str, fallback_urls: Iterable[str] | None = None
    ):
        if not token:
            raise ValueError("Missing connection token")
        self._token = token
        if fallback_urls is not None:
            urls = list(fallback_urls)
            if urls:
                self._urls = ranked_urls(urls[0], urls)

    async def disconnect(self):
        if self.state == "disconnected":
            return
        self._closing = True
        if self._connecting and self._connecting is not asyncio.current_task():
            task = self._connecting
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        runner = self._runner
        if runner and runner is not asyncio.current_task():
            runner.cancel()
            await asyncio.gather(runner, return_exceptions=True)
        if self._session:
            await self._session.close(leave=True)
        self._reset()
        log.info("Left the room")
        self.emit("disconnected", "client_initiated")

    def _active(self):
        if self.state != "connected" or self._session is None:
            raise SessionEnded("Room is not connected")
        return self._session

    async def publish_audio(
        self,
        name: str,
        source: AudioSource,
        *,
        disable_dtx: bool = False,
        track_source: int = 2,
    ):
        session = self._active()
        permissions = self.local_participant.permissions
        if permissions is not None and not permissions.can_publish:
            raise PermissionError("Participant lacks can_publish")
        info, transceiver = await session.publish(
            SourceTrack(source), name, disable_dtx, track_source
        )
        pub = LocalPublication(
            info.sid, name, source, disable_dtx, track_source, transceiver
        )
        self.local_participant.publications[info.sid] = pub
        self.local_participant.emit("track_published", pub)
        self.local_publications.append(pub)
        return pub

    async def unpublish_audio(self, publication: LocalPublication):
        if publication not in self.local_publications:
            return
        self.local_publications.remove(publication)
        local = self.local_participant
        if local:
            local.publications.pop(publication.sid, None)
            local.emit("track_unpublished", publication)
        if publication._restoring:
            await publication._restoring.wait()
            return
        session = self._session
        if self.is_connected and session and not session.ended.is_set():
            await publication._transceiver.stop()
            await session.negotiate()

    async def set_subscribed(self, sids: Iterable[str], subscribe: bool):
        await self._active().send(
            subscription={"track_sids": list(sids), "subscribe": subscribe}
        )

    async def publish_data(
        self,
        data: bytes | str,
        *,
        reliable: bool = True,
        topic: str | None = None,
        destination_sids: Iterable[str] = (),
        timeout: float | None = None,
    ):
        session = self._active()
        permissions = self.local_participant.permissions
        if permissions is not None and not permissions.can_publish_data:
            raise PermissionError("Participant lacks can_publish_data")
        packet = encode_data_packet(
            self.local_participant.sid,
            data.encode() if isinstance(data, str) else data,
            reliable=reliable,
            topic=topic,
            destination_sids=destination_sids,
        )
        async with asyncio.timeout(timeout):
            await session.send_data(packet, "reliable" if reliable else "lossy")

    async def transport_stats(self) -> dict:
        session = self._active()
        return {
            name: await peer.getStats()
            for name, peer in zip(("publisher", "subscriber"), session.peers)
        }
