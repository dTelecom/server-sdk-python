import asyncio
from contextlib import closing

import pytest
from dtelecom_rtc import AudioFrame, AudioSource, Room
from dtelecom_rtc.room import Participant, Publication

from .browser_call import install_audio_echo


@pytest.mark.asyncio
async def test_rejoin_and_disconnect_cancel_blocked_echo_writers():
    frame = AudioFrame.silence(16000, 1, 320)

    class Track:
        def __init__(self):
            self.started = asyncio.Event()
            self.closed = asyncio.Event()

        async def stream(self, sample_rate):
            try:
                self.started.set()
                yield frame
                pytest.fail("Echo writer should be waiting for space")
            finally:
                self.closed.set()

        def stop(self):
            pass

    def subscribe(room, track):
        participant = Participant("PA_peer", "browser")
        pub = Publication("TR_audio", "mic", track=track)
        participant.publications[pub.sid] = pub
        room.remote_participants[participant.sid] = participant
        room.emit("track_subscribed", track, pub, participant)

    evidence = {"browser_frames": 0, "python_tone_frames": 0}
    with closing(AudioSource(16000, queue_ms=20)) as source:
        await source.capture_frame(frame)
        async with asyncio.timeout(2), asyncio.TaskGroup() as writers, Room() as room:
            install_audio_echo(room, writers, source, evidence)
            room.state = "connected"
            first, replacement = Track(), Track()
            subscribe(room, first)
            await first.started.wait()
            # Ranked rejoin removes the old participant roster before restoring tracks.
            room._clear_peers()
            await first.closed.wait()
            subscribe(room, replacement)
            await replacement.started.wait()
        assert replacement.closed.is_set()
        assert evidence["browser_frames"] == 2
