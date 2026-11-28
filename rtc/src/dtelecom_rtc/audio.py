"""Paced PCM16 audio for room publishers and subscribers."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from fractions import Fraction

import av
from aiortc import MediaStreamError, MediaStreamTrack


@dataclass(frozen=True)
class AudioFrame:
    data: bytes
    sample_rate: int
    channels: int = 1

    def __post_init__(self) -> None:
        if self.sample_rate <= 0 or self.channels not in (1, 2):
            raise ValueError(
                "PCM16 requires a positive sample rate and one or two channels"
            )
        if len(self.data) % (2 * self.channels):
            raise ValueError("PCM payload must contain whole interleaved samples")

    @classmethod
    def silence(cls, sample_rate: int, channels: int, samples_per_channel: int):
        return cls(bytes(samples_per_channel * channels * 2), sample_rate, channels)

    @property
    def duration(self) -> float:
        return self.samples_per_channel / self.sample_rate

    @property
    def samples_per_channel(self) -> int:
        return len(self.data) // (2 * self.channels)


class AudioSource:
    """Bounded, paced PCM16 source. A sender can replace its peer connection."""

    def __init__(
        self, sample_rate: int = 48000, channels: int = 1, *, queue_ms: int = 400
    ):
        if (
            sample_rate <= 0
            or sample_rate % 50
            or channels not in (1, 2)
            or queue_ms < 20
        ):
            raise ValueError(
                "Use whole 20 ms frames, one or two channels, and queue_ms >= 20"
            )
        self.sample_rate = sample_rate
        self.channels = channels
        self._chunk_bytes = (sample_rate // 50) * channels * 2
        self._capacity = max(1, queue_ms // 20) * self._chunk_bytes
        self._buffer = bytearray()
        self._writable = asyncio.Event()
        self._writable.set()
        self._empty = asyncio.Event()
        self._empty.set()
        self._closed = False
        self._epoch = 0

    async def capture_frame(self, frame: AudioFrame) -> None:
        if (self.sample_rate, self.channels) != (frame.sample_rate, frame.channels):
            raise ValueError("PCM format must match the audio source")
        offset = 0
        epoch = self._epoch
        while offset < len(frame.data):
            if self._closed:
                raise RuntimeError("Audio source is closed")
            if self._epoch != epoch:
                return
            available = self._capacity - len(self._buffer)
            if not available:
                self._writable.clear()
                await self._writable.wait()
                continue
            end = min(len(frame.data), offset + available)
            self._empty.clear()
            self._buffer.extend(frame.data[offset:end])
            offset = end

    async def drain(self) -> None:
        """Wait until the queued samples have been consumed by the track."""
        await self._empty.wait()

    def clear_queue(self) -> None:
        self._epoch += 1
        self._buffer.clear()
        self._empty.set()
        self._writable.set()

    def close(self) -> None:
        self._closed = True
        self.clear_queue()

    def _read(self) -> bytes:
        if self._closed:
            raise MediaStreamError
        data = bytes(self._buffer[: self._chunk_bytes])
        del self._buffer[: len(data)]
        if not self._buffer:
            self._empty.set()
        self._writable.set()
        return data.ljust(self._chunk_bytes, b"\0")


class SourceTrack(MediaStreamTrack):
    kind = "audio"

    def __init__(self, source: AudioSource):
        super().__init__()
        self.source = source
        self._pts = 0
        self._next: float | None = None

    async def recv(self) -> av.AudioFrame:
        if self.readyState != "live":
            raise MediaStreamError
        clock = asyncio.get_running_loop().time
        if self._next is not None:
            await asyncio.sleep(max(0, self._next - clock()))
        self._next = max(self._next or clock(), clock() - 0.02) + 0.02
        source = self.source
        frame = av.AudioFrame(
            format="s16",
            layout="mono" if source.channels == 1 else "stereo",
            samples=source.sample_rate // 50,
        )
        frame.sample_rate = source.sample_rate
        frame.time_base = Fraction(1, source.sample_rate)
        frame.pts = self._pts
        frame.planes[0].update(source._read())
        self._pts += frame.samples
        return frame


class RemoteAudioTrack:
    def __init__(self, media: MediaStreamTrack):
        self.media = media
        self._ended = asyncio.Event()
        media.on("ended", self._ended.set)

    def stop(self):
        self._ended.set()
        self.media.stop()

    async def stream(
        self, sample_rate: int = 16000, channels: int = 1
    ) -> AsyncIterator[AudioFrame]:
        """Decode to interleaved PCM16 and maintain the audio clock through silence."""
        if sample_rate <= 0 or sample_rate % 50 or channels not in (1, 2):
            raise ValueError("Expected whole 20 ms frames and one or two channels")
        converter = av.AudioResampler(
            format="s16", layout="mono" if channels == 1 else "stereo", rate=sample_rate
        )
        samples = sample_rate // 50
        silence = AudioFrame(bytes(samples * channels * 2), sample_rate, channels)
        next_pts: int | None = None
        covered = 0
        clock = asyncio.get_running_loop().time
        deadline = clock()
        read = asyncio.create_task(self.media.recv())
        ended = asyncio.create_task(self._ended.wait())
        try:
            while True:
                timeout = None if next_pts is None else max(0.0, deadline - clock())
                done, _ = await asyncio.wait(
                    [read, ended], timeout=timeout, return_when=asyncio.FIRST_COMPLETED
                )
                if ended in done:
                    return
                if not done:
                    covered += samples
                    deadline = max(deadline, clock() - 0.02) + 0.02
                    yield silence
                    continue
                frame = read.result()
                read = asyncio.create_task(self.media.recv())
                start = (
                    round(frame.pts * frame.time_base * sample_rate)
                    if frame.pts is not None
                    else next_pts
                )
                if start is not None and next_pts is not None:
                    gap = min(3 * sample_rate, max(0, start - next_pts - covered))
                    while gap > 0:
                        count = min(samples, gap)
                        yield AudioFrame(
                            silence.data[: count * channels * 2], sample_rate, channels
                        )
                        gap -= count
                covered = 0
                # Resample frame data independently of RTP timestamp jumps.
                frame.pts = None
                for pcm in converter.resample(frame):
                    yield AudioFrame(
                        bytes(pcm.planes[0])[: pcm.samples * channels * 2],
                        sample_rate,
                        channels,
                    )
                duration = frame.samples / frame.sample_rate
                next_pts = (start or 0) + round(duration * sample_rate)
                deadline = clock() + max(0.06, duration)
        except MediaStreamError:
            return
        finally:
            read.cancel()
            ended.cancel()
            await asyncio.gather(read, ended, return_exceptions=True)
