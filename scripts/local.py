"""Launch replicas and a client on this machine, then clean up on exit."""

import argparse
from pathlib import Path
import subprocess
import tempfile
import time

from keys import generate, replica_ids

ROOT = Path(__file__).resolve().parents[1]
BINARY = ROOT / "build" / "bench"


def run(config, ids, keys):
    processes = {}
    try:
        for role in [*reversed(ids), "client"]:
            processes[role] = subprocess.Popen([BINARY, config, str(role), keys])
        while processes:
            for role, process in list(processes.items()):
                code = process.poll()
                if code is None:
                    continue
                if code != 0:
                    raise SystemExit(f"{role} exited with code {code}")
                del processes[role]
            time.sleep(0.02)
    finally:
        for process in processes.values():
            process.terminate()
        for process in processes.values():
            process.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", nargs="?", type=Path, default=ROOT / "configs/local.conf")
    parser.add_argument("--protocol", choices=["shabdiz", "forget_it"])
    parser.add_argument("--pipeline", choices=["on", "off"])
    parser.add_argument("--in-flight", type=int)
    args = parser.parse_args()
    if not BINARY.is_file():
        raise SystemExit("Run make -j4 first")
    ids = replica_ids(args.config)
    overrides = {"protocol": args.protocol, "pipeline": args.pipeline,
                 "in_flight": args.in_flight}
    lines = []
    for line in args.config.read_text().splitlines():
        fields = line.partition("#")[0].split()
        if fields and overrides.get(fields[0]) is not None:
            continue
        lines.append(line)
    for key, value in overrides.items():
        if value is not None:
            lines.append(f"{key} {value}")
    with tempfile.TemporaryDirectory() as tmp:
        config = Path(tmp) / "run.conf"
        config.write_text("\n".join(lines) + "\n")
        keys = Path(tmp) / "keys"
        generate(ids, keys)
        run(config, ids, keys)


if __name__ == "__main__":
    main()
