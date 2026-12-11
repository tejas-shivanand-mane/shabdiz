"""Check real processes over distinct loopback IPs with a common TCP port."""

import json
import re
from pathlib import Path
import socket
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]


def run(config, replicas, protocol, pipeline, in_flight, catch_up="on", crashes=()):
    with socket.socket() as listener:
        listener.bind(("0.0.0.0", 0))
        port = listener.getsockname()[1]
        with socket.socket() as client_listener:
            client_listener.bind(("0.0.0.0", 0))
            client_port = client_listener.getsockname()[1]
    endpoints = [f"replica {i} 127.0.0.{i} {port} {client_port}" for i in range(1, replicas + 1)]
    duration = len(crashes) + 2 if crashes else 1
    failures = []
    for second, replica in enumerate(crashes, 1):
        failures.extend(["--crash", f"{replica}@{second}"])
    config.write_text(f"protocol shabdiz\nbatch_size 100\nwarmup_seconds 0\nseconds {duration}\n"
                      + "\n".join(endpoints) + "\n")
    completed = subprocess.run([
        sys.executable, ROOT / "scripts/local.py", config,
        "--protocol", protocol, "--pipeline", pipeline, "--in-flight", str(in_flight),
        "--catch-up", catch_up, *failures,
    ], capture_output=True, text=True, timeout=30)
    assert completed.returncode == 0, completed.stderr
    if crashes:
        # ACKs must resume after the last crash. A pre-crash aggregate is insufficient.
        samples = re.findall(r"CLIENT_SEC\] sec=(\d+) requests=(\d+)", completed.stderr)
        assert any(int(t) > len(crashes) + 1 and int(n) > 0 for t, n in samples), completed.stderr
        if 1 in crashes:
            assert "switched ACKs" in completed.stderr
    result = json.loads(completed.stdout)
    assert result["protocol"] == protocol
    assert result["verified_replicas"] == replicas - len(crashes)
    assert result["in_flight"] == in_flight
    assert 0 < result["acked_ops"] <= result["executed_batches"] * 100
    assert abs(result["acked_ops"] / duration - result["throughput_ops_sec"]) < 0.0001
    assert result["workload"] == "WORKLOAD_W" and result["client_threads"] == 2
    assert result["in_flight_per_thread"] * result["client_threads"] == in_flight
    assert result["executed_ops"] == result["executed_batches"] * 100
    assert result["client_frames_per_replica"] == result["executed_ops"] + result["partial_ops"]
    assert 0 <= result["partial_ops"] < 100
    assert result["mean_latency_ms"] > 0
    assert result["proposals"] > 0
    if protocol == "shabdiz":
        assert result["catch_up"] == (catch_up == "on")
        assert result["pipeline"] == (pipeline == "on")
        if pipeline == "off":
            assert result["early_proposal_pct"] == 0
    else:
        assert result["pipeline"] is None and result["catch_up"] is None
    print(f"Verified {result['verified_replicas']}/{replicas} replicas, catch_up={result['catch_up']}, {protocol}, pipeline={result['pipeline']}, "
          f"{in_flight} outstanding writes")


with tempfile.TemporaryDirectory() as directory:
    path = Path(directory) / "test.conf"
    run(path, 4, "shabdiz", "on", 400)
    run(path, 4, "shabdiz", "off", 400)
    run(path, 7, "shabdiz", "on", 100)
    run(path, 4, "forget_it", "off", 400)
    run(path, 4, "shabdiz", "on", 150)

    run(path, 4, "shabdiz", "on", 400, "off", (1,))
    run(path, 7, "shabdiz", "off", 400, "on", (1, 2))

    bad = path.read_text().replace("batch_size 100", "batch_size 100\nin_flight 101")
    path.write_text(bad)
    rejected = subprocess.run([ROOT / "build/bench", path, "client"], text=True,
                              capture_output=True, timeout=3)
    assert rejected.returncode != 0 and "divisible by client_threads" in rejected.stderr
