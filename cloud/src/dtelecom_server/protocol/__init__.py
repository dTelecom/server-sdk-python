"""Message types from dTelecom/protocol v1.0.23 in an isolated descriptor pool."""

from functools import lru_cache
from importlib.resources import files

from google.protobuf import descriptor_pb2, descriptor_pool, message_factory, timestamp_pb2
from google.protobuf.message import Message


@lru_cache(maxsize=1)
def _wire_pool() -> descriptor_pool.DescriptorPool:
    pool = descriptor_pool.DescriptorPool()
    pool.AddSerializedFile(timestamp_pb2.DESCRIPTOR.serialized_pb)
    descriptors = descriptor_pb2.FileDescriptorSet.FromString(
        files(__package__).joinpath("wire.pb").read_bytes()
    )
    for file in descriptors.file:
        pool.Add(file)
    return pool


@lru_cache(maxsize=None)
def message_type(name: str) -> type[Message]:
    """Return a message class by its fork schema name, for example SignalRequest."""
    return message_factory.GetMessageClass(_wire_pool().FindMessageTypeByName("livekit." + name))
