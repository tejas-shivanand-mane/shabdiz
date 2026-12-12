"""Launch replicas and a client on this machine, then clean up on exit."""

import argparse
from pathlib import Path
import subprocess
import sys
import tempfile
import time

from keys import generate, replica_ids

ROOT = Path(__file__).resolve().parents[1]
BINARY = ROOT / "build" / "bench"


def run(config, ids, keys, crashes, budget):
    processes = {}
    try:
        for role in reversed(ids):
            processes[role] = subprocess.Popen([BINARY, config, str(role), keys])
        client = processes["client"] = subprocess.Popen(
            [BINARY, config, "client", keys], stderr=subprocess.PIPE if crashes else None, text=True)
        # The client clock starts when the replicas are ready. Use its completed
        # seconds, including warmup, so startup time cannot shift the failures.
        if crashes:
            for line in client.stderr:
                sys.stderr.write(line)
                if line.startswith("[CLIENT_SEC] "):
                    second = int(line.split()[1].split("=")[1])
                    for role in list(crashes):
                        if crashes[role] == second:
                            print(f"Stopping replica {role} after second {second}", file=sys.stderr)
                            processes[role].kill()
                            del crashes[role]
            if crashes:
                raise SystemExit("The trial ended before the requested failures")
        stop_by = None
        while processes:
            if stop_by is not None and time.monotonic() >= stop_by:
                break
            for role, process in list(processes.items()):
                code = process.poll()
                if code is None:
                    continue
                if code != 0:
                    if role == "client" or not budget:
                        raise SystemExit(f"{role} exited with code {code}")
                    budget -= 1
                    print(f"Replica {role} exited with code {code}", file=sys.stderr)
                if role == "client":
                    stop_by = time.monotonic() + 2
                del processes[role]
            time.sleep(0.02)
    finally:
        for process in processes.values():
            process.terminate()
        for process in processes.values():
            try:
                process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", nargs="?", type=Path, default=ROOT / "configs/local.conf")
    parser.add_argument("--protocol", choices=[
        "shabdiz", "forget_it", "tetrabft", "simple_it", "simple_it_bracha",
        "pbft", "pbft_fixed", "pbft_rotating"])
    parser.add_argument("--pbft-timeout-ms", type=int, help="PBFT initial view timeout (default 2000)")
    parser.add_argument("--pipeline", choices=["on", "off"])
    parser.add_argument("--catch-up", choices=["on", "off"])
    parser.add_argument("--in-flight", type=int)
    parser.add_argument("--crash", action="append", metavar="ID@SECOND", default=[],
                        help="Stop a local Shabdiz or PBFT replica after a client second. Repeat up to f times.")
    args = parser.parse_args()
    if not BINARY.is_file():
        raise SystemExit("Run make -j4 first")
    ids = replica_ids(args.config)
    overrides = {"protocol": args.protocol, "pipeline": args.pipeline,
                 "catch_up": args.catch_up, "in_flight": args.in_flight,
                 "pbft_timeout_ms": args.pbft_timeout_ms}
    lines = []
    for line in args.config.read_text().splitlines():
        fields = line.partition("#")[0].split()
        if fields and overrides.get(fields[0]) is not None:
            continue
        lines.append(line)
    for key, value in overrides.items():
        if value is not None:
            lines.append(f"{key} {value}")
    settings = {parts[0]: parts[1] for line in lines
                if len(parts := line.partition("#")[0].split()) == 2}
    protocol = settings.get("protocol")
    pbft = protocol in ("pbft", "pbft_fixed", "pbft_rotating")
    budget = (len(ids) - 1) // 3 if protocol == "shabdiz" or pbft else 0
    duration = int(settings.get("warmup_seconds", 2)) + int(settings.get("seconds", 10))
    crashes = {}
    for spec in args.crash:
        try:
            role, second = map(int, spec.split("@"))
        except ValueError:
            parser.error("Use --crash ID@SECOND")
        if role not in ids or role in crashes or not 1 <= second < duration:
            parser.error("Use a distinct configured ID and a second within the run")
        crashes[role] = second
    if len(crashes) > budget:
        parser.error(f"This configuration tolerates {budget} replica crashes")
    with tempfile.TemporaryDirectory() as tmp:
        config = Path(tmp) / "run.conf"
        config.write_text("\n".join(lines) + "\n")
        keys = Path(tmp) / "keys"
        generate(ids, keys, pbft=pbft)
        run(config, ids, keys, crashes, budget)


if __name__ == "__main__":
    main()
