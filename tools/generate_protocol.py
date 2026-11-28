"""Generate the dTelecom wire descriptor set from the pinned protocol checkout."""
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

REVISION = "570872bd5bbd503945abd535250fee922e75c655"
SCHEMAS = ["livekit_models", "livekit_rtc", "livekit_room", "livekit_webhook",
           "livekit_egress", "livekit_ingress"]
DESTINATION = Path(__file__).resolve().parents[1] / "cloud/src/dtelecom_server/protocol/wire.pb"


def generate(checkout: Path) -> None:
    with TemporaryDirectory() as tmp:
        filenames = [schema + ".proto" for schema in SCHEMAS]
        for filename in filenames:
            data = subprocess.check_output(["git", "-C", checkout, "show", f"{REVISION}:{filename}"])
            (Path(tmp) / filename).write_bytes(data)
        subprocess.run(["protoc", f"--proto_path={tmp}", f"--descriptor_set_out={DESTINATION}",
                        *filenames], check=True)


if __name__ == "__main__":
    generate(Path(sys.argv[1]))
