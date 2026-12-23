"""Launch replicas and a client on this machine, then clean up on exit."""

import argparse
import json
import signal
from pathlib import Path
import subprocess
import sys
import tempfile
import time

from keys import generate, replica_ids, extra_clients

ROOT = Path(__file__).resolve().parents[1]
BINARY = ROOT / "build" / "bench"


def run(config, ids, keys, crashes, warmup, duration, replica_log_dir=None, targets=None):
    binary = BINARY.with_name("bench_failure") if targets else BINARY
    schedule = dict(crashes)
    samples = {}
    processes = {}
    aux_logs = []
    stopped = set()
    try:
        for role in reversed(ids):
            cmd = [binary, config, str(role), keys, *(targets or {}).get(str(role), [])]
            if replica_log_dir is None:
                processes[role] = subprocess.Popen(cmd)
            else:
                with (replica_log_dir / f"{role}.log").open("w") as log:
                    processes[role] = subprocess.Popen(cmd, stderr=log)
        for i in range(1, extra_clients(config) + 1):
            role = f"load-{i}"
            # Isolate concurrent writers. A shared stderr can splice two
            # CLIENT_SEC records together even in a failure-free trial.
            aux_logs.append(keys.parent / (role + ".log"))
            with aux_logs[-1].open("w") as log:
                processes[role] = subprocess.Popen([binary, config, role, keys], stderr=log)
        client = processes["client"] = subprocess.Popen(
            [binary, config, "client", keys], stdout=subprocess.PIPE,
            stderr=subprocess.PIPE if crashes else None, text=True)
        # The client clock starts when the replicas are ready. Use its completed
        # seconds, including warmup, so startup time cannot shift the failures.
        if crashes:
            for line in client.stderr:
                sys.stderr.write(line)
                if line.startswith("[CLIENT_SEC] "):
                    second = int(line.split()[1].split("=")[1])
                    samples[second] = int(line.split()[2].split("=")[1])
                    for role in list(crashes):
                        if crashes[role] == second:
                            print(f"Stopping replica {role} after second {second}", file=sys.stderr)
                            if processes[role].poll() is not None:
                                raise SystemExit(f"Replica {role} exited before its scheduled crash")
                            processes[role].kill()
                            print(f"[CRASH] second={second} replica={role} unix_ms={time.time_ns()//1000000}",
                                  file=sys.stderr, flush=True)
                            stopped.add(role)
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
                if targets and str(role) in targets:
                    if code != 99:
                        raise SystemExit(f"Expected a role crash for {role}, got {code}")
                    stopped.add(role)
                elif code != 0:
                    if role not in stopped or code != -signal.SIGKILL:
                        raise SystemExit(f"{role} exited with code {code}")
                    print(f"Replica {role} exited with code {code}", file=sys.stderr)
                if role == "client":
                    stop_by = time.monotonic() + 2
                del processes[role]
            time.sleep(0.02)
        if processes:
            raise SystemExit("A process failed to exit after verification")
        result = json.load(client.stdout)
        expected = set(ids) - stopped
        verified = set(map(int, result["verified_ids"].split(",")))
        if verified != expected:
            raise SystemExit(f"Expected survivors {sorted(expected)}, verified {sorted(verified)}")
        if targets:
            schedule = {int(i): int(args[1]) for i, args in targets.items()}
        result["crashes"] = ",".join(f"{i}@{s}" for i, s in schedule.items()) or "none"
        if schedule and not targets:
            for path in aux_logs:
                for line in path.read_text().splitlines():
                    if line.startswith("[CLIENT_SEC] "):
                        second = int(line.split()[1].split("=")[1])
                        samples[second] += int(line.split()[2].split("=")[1])
            # Ignore the one-second bucket overlapping the supervisor's kill.
            # Keep every subsequent measurement bucket, including zero ACKs.
            start = max(warmup, max(schedule.values()) + 1)
            after = [samples[s] for s in range(start + 1, duration + 1)]
            result.update(post_crash_seconds=len(after), post_crash_zero_seconds=after.count(0),
                          post_crash_ops_sec=sum(after) / len(after) if after else None)
        print(json.dumps(result))
    finally:
        for process in processes.values():
            process.terminate()
        for process in processes.values():
            try:
                process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        # Preserve auxiliary diagnostics even if a process failed.
        for path in aux_logs:
            if path.exists():
                sys.stderr.write(path.read_text(errors="replace"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", nargs="?", type=Path, default=ROOT / "configs/local.conf")
    parser.add_argument("--protocol", choices=[
        "shabdiz", "iths", "forget_it", "tetrabft", "simple_it", "simple_it_bracha",
        "pbft", "pbft_fixed", "pbft_rotating"])
    parser.add_argument("--skip-failed-leaders", choices=["on", "off"])
    parser.add_argument("--delta-ms", type=int, help="Network delay bound for IT-HS, Forget-IT, Simple-IT and TetraBFT")
    parser.add_argument("--pbft-timeout-ms", type=int, help="PBFT initial view timeout (default 2000)")
    parser.add_argument("--pipeline", choices=["on", "off"])
    parser.add_argument("--catch-up", choices=["on", "off"])
    parser.add_argument("--shabdiz-diagnostics", choices=["on", "off"],
                        help="Trace Shabdiz delays and sample recovery during debugging (default off)")
    parser.add_argument("--communication-counters", choices=["on", "off"],
                        help="Report completed replica consensus frames at shutdown (default off)")
    parser.add_argument("--replica-log-dir", type=Path, help="Write replica logs separately in this directory")
    parser.add_argument("--in-flight", type=int)
    parser.add_argument("--input-window-batches", type=int, help="Active write batches per replica (default 8)")
    parser.add_argument("--crash", action="append", metavar="ID@SECOND", default=[],
                        help="Stop a local replica after a client second. Repeat up to f times.")
    parser.add_argument("--crash-mode", choices=["leader", "non_leader"])
    args = parser.parse_args()
    binary = BINARY.with_name("bench_failure") if args.crash_mode else BINARY
    if not binary.is_file():
        raise SystemExit(f"Run make -j4 build/{binary.name} first")
    ids = replica_ids(args.config)
    overrides = {"protocol": args.protocol, "pipeline": args.pipeline,
                 "catch_up": args.catch_up, "in_flight": args.in_flight,
                 "shabdiz_diagnostics": args.shabdiz_diagnostics,
                 "communication_counters": args.communication_counters,
                 "input_window_batches": args.input_window_batches,
                 "skip_failed_leaders": args.skip_failed_leaders, "delta_ms": args.delta_ms,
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
    budget = (len(ids) - 1) // 3
    duration = int(settings.get("warmup_seconds", 2)) + int(settings.get("seconds", 10)) + int(settings.get("cooldown_seconds", 0))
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
    targets = None
    if args.crash_mode:
        from studies import crash_args
        end = duration - int(settings.get("cooldown_seconds", 0))
        seconds = list(crashes.values())
        if not seconds or seconds != sorted(set(seconds)) or seconds[-1] >= end - 1:
            parser.error("Use increasing crash times and leave one full second after the last exit")
        targets = crash_args(dict(events=[(s, i) for i, s in crashes.items()], end=end,
                                  crash_mode=args.crash_mode))
        crashes = {}
    with tempfile.TemporaryDirectory() as tmp:
        config = Path(tmp) / "run.conf"
        config.write_text("\n".join(lines) + "\n")
        keys = Path(tmp) / "keys"
        generate(ids, keys, pbft=pbft, extra=extra_clients(config))
        run(config, ids, keys, crashes, int(settings.get("warmup_seconds", 2)), duration, args.replica_log_dir, targets)


if __name__ == "__main__":
    main()
