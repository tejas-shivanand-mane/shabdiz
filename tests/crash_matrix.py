"""Optional process-level check of every mode with f=2 crashed replicas.

Run after make. Keep each configuration, log and result, including failed
attempts. This short test checks progress and agreement, not performance.
"""

import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
MODES = [("shabdiz", "on"), ("shabdiz", "off")] + [
    (p, "off") for p in ("iths", "forget_it", "tetrabft", "simple_it", "simple_it_bracha",
                         "pbft_fixed", "pbft_rotating")
]


def check(prefix, protocol, pipeline, hints):
    config = prefix.with_suffix(".conf")
    with socket.socket() as a, socket.socket() as b:
        a.bind(("", 0))
        b.bind(("", 0))
        peer, client = a.getsockname()[1], b.getsockname()[1]
    config.write_text(
        f"protocol {protocol}\npipeline {pipeline}\ncatch_up on\nskip_failed_leaders {hints}\n"
        "input_window_batches 14\nin_flight 400\nbatch_size 100\nclient_threads 2\nreplica_delay_us 2000\n"
        "delta_ms 60\npbft_timeout_ms 250\nseconds 9\nwarmup_seconds 0\n"
        + "".join(f"replica {i} 127.0.0.{i} {peer} {client}\n" for i in range(1, 8)))
    args = [sys.executable, ROOT / "scripts/local.py", config, "--crash", "1@1", "--crash", "2@2"]
    prefix.mkdir()
    args.extend(["--replica-log-dir", prefix])
    result = prefix.with_suffix(".json")
    with result.open("w") as out, prefix.with_suffix(".log").open("w") as err:
        with subprocess.Popen(args, stdout=out, stderr=err, start_new_session=True) as process:
            try:
                code = process.wait(timeout=45)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                raise
    if code:
        raise RuntimeError(f"runner exited with code {code}")
    r = json.loads(result.read_text())
    expected = dict(benchmark_version=12, protocol=protocol, skip_failed_leaders=hints == "on",
                    pipeline=pipeline == "on" if protocol == "shabdiz" else None,
                    catch_up=True if protocol == "shabdiz" else None, replica_delay_us=2000,
                    verified_ids="3,4,5,6,7", crashes="1@1,2@2", post_crash_seconds=6)
    if any(r.get(k) != v for k, v in expected.items()) or r["post_crash_ops_sec"] <= 0:
        raise RuntimeError("incorrect configuration, failed verification or no post-crash progress")
    rotations = []
    for replica in range(3, 8):
        lines = (prefix / f"{replica}.log").read_text().splitlines()
        changes = [line.split(" epoch=")[1] for line in lines if line.startswith("[LEADER_POOL]")]
        if hints == "on":
            if not changes or not changes[-1].endswith(" excluded=1,2 eligible=5 quorum=5"):
                raise RuntimeError(f"replica {replica} retained failed proposers or changed quorum")
        elif changes:
            raise RuntimeError("timer-only trial changed the leader pool")
        rotations.append(changes)
    if any(changes != rotations[0] for changes in rotations):
        raise RuntimeError("survivors installed different proposer schedules")
    return r["post_crash_zero_seconds"]


if __name__ == "__main__":
    results = ROOT / "results"
    results.mkdir(exist_ok=True)
    folder = Path(tempfile.mkdtemp(prefix="crash-matrix-", dir=results))
    print(folder, flush=True)
    failed = 0
    for hints in ("on", "off"):
        for mode, pipeline in MODES:
            stem = f"{mode}-pipeline-{pipeline}-hints-{hints}"
            try:
                zeros = check(folder / stem, mode, pipeline, hints)
                print(stem, "verified survivors 3–7, zero-ACK seconds", zeros, flush=True)
            except (RuntimeError, subprocess.TimeoutExpired, ValueError, KeyError) as e:
                failed += 1
                print(stem, "FAILED", e, flush=True)
    if failed:
        sys.exit(f"{failed} failed trials. See {folder}")
