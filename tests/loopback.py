"""Check real processes over distinct loopback IPs with a common TCP port."""

import json
from pathlib import Path
import socket
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]


def run(config, replicas, protocol, pipeline, in_flight):
    with socket.socket() as listener:
        listener.bind(("0.0.0.0", 0))
        port = listener.getsockname()[1]
        with socket.socket() as client_listener:
            client_listener.bind(("0.0.0.0", 0))
            client_port = client_listener.getsockname()[1]
    endpoints = [f"replica {i} 127.0.0.{i} {port} {client_port}" for i in range(1, replicas + 1)]
    config.write_text("protocol shabdiz\nbatch_size 100\nwarmup_seconds 0\nseconds 1\n"
                      + "\n".join(endpoints) + "\n")
    completed = subprocess.run([
        sys.executable, ROOT / "scripts/local.py", config,
        "--protocol", protocol, "--pipeline", pipeline, "--in-flight", str(in_flight),
    ], stdout=subprocess.PIPE, text=True, check=True, timeout=25)
    result = json.loads(completed.stdout)
    assert result["protocol"] == protocol
    assert result["verified_replicas"] == replicas
    assert result["in_flight"] == in_flight
    assert 0 < result["acked_ops"] <= result["executed_batches"] * 100
    assert result["acked_ops"] == result["throughput_ops_sec"]
    assert result["workload"] == "WORKLOAD_W" and result["client_threads"] == 2
    assert result["in_flight_per_thread"] * result["client_threads"] == in_flight
    assert result["executed_ops"] == result["executed_batches"] * 100
    assert result["client_frames_per_replica"] == result["executed_ops"] + result["partial_ops"]
    assert 0 <= result["partial_ops"] < 100
    assert result["mean_latency_ms"] > 0
    assert result["proposals"] > 0
    if protocol == "shabdiz":
        assert result["pipeline"] == (pipeline == "on")
        if pipeline == "off":
            assert result["early_proposal_pct"] == 0
    else:
        assert result["pipeline"] is None
    print(f"Verified {replicas} replicas, {protocol}, pipeline={result['pipeline']}, "
          f"{in_flight} outstanding writes")


with tempfile.TemporaryDirectory() as directory:
    path = Path(directory) / "test.conf"
    run(path, 4, "shabdiz", "on", 400)
    run(path, 4, "shabdiz", "off", 400)
    run(path, 7, "shabdiz", "on", 100)
    run(path, 4, "forget_it", "off", 400)
    run(path, 4, "shabdiz", "on", 150)

    bad = path.read_text().replace("batch_size 100", "batch_size 100\nin_flight 101")
    path.write_text(bad)
    rejected = subprocess.run([ROOT / "build/bench", path, "client"], text=True,
                              capture_output=True, timeout=3)
    assert rejected.returncode != 0 and "divisible by client_threads" in rejected.stderr
