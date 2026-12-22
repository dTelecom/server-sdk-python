"""Decode the shared dTelecom vectors with the installed wheel or explicit checkout."""

import argparse
import json
import sys
from importlib.metadata import version
from pathlib import Path


def check(label, room_type, participant_type, cases):
    for name in ("room", "participant", "local"):
        vector = cases[name]
        data = bytes.fromhex(vector["hex"])
        message = (room_type if name == "room" else participant_type).FromString(data)
        fields = ("sid", "key") if name == "room" else ("sid", "identity", "relayed", "rttMs")
        for field in fields:
            value = getattr(message, "rtt_ms" if field == "rttMs" else field)
            if value != vector[field] or type(value) is not type(vector[field]):
                raise ValueError(f"{label} {name}.{field} differs from dTelecom wire fixture")
        if message.SerializeToString(deterministic=True) != data:
            raise ValueError(f"{label} changed {name} wire bytes")
    print(f"{label} passed all dTelecom wire vectors")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("module", choices=("dtelecom_server", "dtelecom_rtc"))
    parser.add_argument("--source", action="store_true", help="use explicit checkout imports")
    args = parser.parse_args()
    here = Path(__file__).resolve().parent
    if args.source:
        sys.path[:0] = [str(here.parents[1] / package / "src") for package in ("cloud", "rtc")]
    import dtelecom_server as cloud

    cases = json.loads((here / "wire.json").read_text())
    check_origin(here, args.source, cloud, "cloud", "dtelecom-server-sdk")
    check("cloud", cloud.Room, cloud.ParticipantInfo, cases)
    if args.module == "dtelecom_rtc":
        import dtelecom_rtc as rtc

        check_origin(here, args.source, rtc, "rtc", "dtelecom-rtc")
        check("rtc", rtc.RoomInfo, rtc.ParticipantInfo, cases)


def check_origin(here, source, module, project, dist):
    root = here.parents[1] / project / "src" if source else Path(sys.prefix)
    if not Path(module.__file__).resolve().is_relative_to(root.resolve()):
        raise RuntimeError(f"Unexpected import location for {dist}")
    print(dist, "checkout" if source else version(dist))


if __name__ == "__main__":
    main()
