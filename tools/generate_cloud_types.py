"""Generate typing declarations for the fork messages used by Cloud room and webhook APIs."""
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory

from google.protobuf import descriptor_pb2, timestamp_pb2

PACKAGE = Path(__file__).resolve().parents[1] / "cloud/src/dtelecom_server"
SCHEMAS = ("livekit_models", "livekit_room", "livekit_webhook", "livekit_egress", "livekit_ingress")


def generate() -> None:
    descriptors = descriptor_pb2.FileDescriptorSet.FromString((PACKAGE / "protocol/wire.pb").read_bytes())
    descriptors.file.add().ParseFromString(timestamp_pb2.DESCRIPTOR.serialized_pb)
    destination = PACKAGE / "_typing"
    destination.mkdir(exist_ok=True)
    with TemporaryDirectory() as directory:
        source = Path(directory) / "wire.pb"
        source.write_bytes(descriptors.SerializeToString())
        subprocess.run(["protoc", f"--descriptor_set_in={source}", f"--pyi_out={directory}",
                        *[schema + ".proto" for schema in SCHEMAS]], check=True)
        for generated in Path(directory).glob("*.pyi"):
            text = re.sub(r"^import (livekit_\w+_pb2) as ", r"from . import \1 as ",
                          generated.read_text(), flags=re.MULTILINE)
            (destination / generated.name).write_text(text)


if __name__ == "__main__":
    generate()
