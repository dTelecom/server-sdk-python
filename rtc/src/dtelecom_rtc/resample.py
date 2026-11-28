"""PCM16 resampling with the speech-oriented filters exposed by the Node SDK."""

from array import array
from math import floor

from .audio import AudioFrame


def resample(frame: AudioFrame, sample_rate: int) -> AudioFrame:
    """Resample interleaved PCM16 while preserving the channels."""
    if sample_rate <= 0:
        raise ValueError("sample_rate must be positive")
    if frame.sample_rate == sample_rate:
        return frame
    channels = frame.channels
    source = array("h")
    source.frombytes(frame.data)
    output = array("h")
    length = frame.samples_per_channel
    source_rate = frame.sample_rate
    if source_rate > sample_rate and source_rate % sample_rate == 0:
        width = source_rate // sample_rate
        for first in range(0, length - width + 1, width):
            for channel in range(channels):
                begin = first * channels + channel
                value = sum(source[begin : begin + width * channels : channels]) / width
                output.append(floor(value + 0.5))
    else:
        size = floor(length * sample_rate / source_rate + 0.5)
        for i in range(size):
            a, remainder = divmod(i * source_rate, sample_rate)
            b = min(a + 1, length - 1)
            for channel in range(channels):
                left, right = (
                    source[a * channels + channel],
                    source[b * channels + channel],
                )
                output.append(
                    floor(left + (right - left) * remainder / sample_rate + 0.5)
                )
    return AudioFrame(output.tobytes(), sample_rate, channels)


def downsample(frame: AudioFrame, sample_rate: int) -> AudioFrame:
    if frame.sample_rate < sample_rate:
        raise ValueError("Output sample rate must be at most the input rate")
    return resample(frame, sample_rate)


def upsample(frame: AudioFrame, sample_rate: int) -> AudioFrame:
    if frame.sample_rate > sample_rate:
        raise ValueError("Output sample rate must be at least the input rate")
    return resample(frame, sample_rate)
