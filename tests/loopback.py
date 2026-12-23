"""Check real processes over distinct loopback IPs with a common TCP port."""

import json
import re
from pathlib import Path
import socket
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]


def run(config, replicas, protocol, pipeline, in_flight, catch_up="on", crashes=(), delay_us=0,
        skip=True, diagnostics=False):
    with socket.socket() as listener:
        listener.bind(("0.0.0.0", 0))
        port = listener.getsockname()[1]
        with socket.socket() as client_listener:
            client_listener.bind(("0.0.0.0", 0))
            client_port = client_listener.getsockname()[1]
    endpoints = [f"replica {i} 127.0.0.{i} {port} {client_port}" for i in range(1, replicas + 1)]
    duration = len(crashes) + 2 if crashes else 1
    if delay_us >= 30000:
        duration = max(duration, 2)  # Exercise the periodic recovery timer.
    failures = []
    for second, replica in enumerate(crashes, 1):
        failures.extend(["--crash", f"{replica}@{second}"])
    pbft = protocol.startswith("pbft")
    failures.extend(["--skip-failed-leaders", "on" if skip else "off"])
    if diagnostics:
        failures.extend(["--shabdiz-diagnostics", "on"])
    if not skip:
        failures.extend(["--delta-ms", "40"])
    if pbft and crashes and not skip:
        failures.extend(["--pbft-timeout-ms", "180"])
    config.write_text(f"protocol shabdiz\nbatch_size 100\nwarmup_seconds 0\nseconds {duration}\n"
                      + f"replica_delay_us {delay_us}\n" + "\n".join(endpoints) + "\n")
    completed = subprocess.run([
        sys.executable, ROOT / "scripts/local.py", config,
        "--protocol", protocol, "--pipeline", pipeline, "--in-flight", str(in_flight),
        "--catch-up", catch_up, *failures,
    ], capture_output=True, text=True, timeout=30)
    assert completed.returncode == 0, completed.stderr
    assert "[CLIENT_SEC]" in completed.stderr and "[CLIENT_DELIVERY]" in completed.stderr
    assert "[COMMUNICATION]" not in completed.stderr
    recovery = [line for line in completed.stderr.splitlines() if "[SHABDIZ_RECOVERY]" in line]
    if not diagnostics:
        assert "[SHABDIZ_DELAY]" not in completed.stderr
        assert all("event=final" in line for line in recovery)
    if protocol != "shabdiz":
        assert not recovery
    else:
        totals = [dict(re.findall(r"(\w+)=(\w+)", line)) for line in recovery if "event=final" in line]
        assert sorted(int(t["replica"]) for t in totals) == [
            i for i in range(1, replicas + 1) if i not in crashes], completed.stderr
        for t in totals:
            assert int(t["diagnostics"]) == int(diagnostics)
            assert int(t["get_block_tx"]) >= int(t["retries"])
            assert int(t["block_data_rx"]) == sum(int(t[k]) for k in ("used", "ignored", "invalid"))
            assert int(t["invalid"]) == 0
    if diagnostics:
        assert any("event=sample" in line for line in recovery), completed.stderr
        logs = [line for line in completed.stderr.splitlines() if "[SHABDIZ_DELAY]" in line]
        for event in ("waiting", "proposal", "commit"):
            assert any(f"event={event} " in line and "leader=" in line and "queued_bytes=" in line
                       and "decided_by=" in line for line in logs), completed.stderr
    if crashes:
        # ACKs must resume after the last crash. A pre-crash aggregate is insufficient.
        samples = re.findall(r"CLIENT_SEC\] sec=(\d+) requests=(\d+)", completed.stderr)
        assert any(int(t) > len(crashes) + 1 and int(n) > 0 for t, n in samples), completed.stderr
    result = json.loads(completed.stdout)
    assert result["benchmark_version"] == 12
    assert result["client_delivery"] == "broadcast_f_plus_one"
    assert result["confirmations_required"] == (replicas - 1) // 3 + 1
    assert result["max_async_per_client"] == in_flight
    assert result["workload_seed"] == 1
    assert result["zipfian_n"] == 1000000 and result["zipfian_alpha"] == 0.99
    assert result["protocol"] == ("pbft_fixed" if protocol == "pbft" else protocol)
    if pbft:
        assert result["pbft_timeout_ms"] == (180 if crashes and not skip else 2000)
        changes = [int(v) for v in re.findall(r"new_views=(\d+)", completed.stderr)]
        assert len(changes) == replicas - len(crashes)
        if crashes or protocol == "pbft_rotating":
            assert min(changes) > 0
        else:
            assert max(changes) == 0
    else:
        assert result["pbft_timeout_ms"] is None
    assert result["skip_failed_leaders"] == skip
    assert result["delta_ms"] == (None if pbft or protocol == "shabdiz" else 1000 if skip else 40)
    assert result["verified_ids"] == ",".join(str(i) for i in range(1, replicas+1) if i not in crashes)
    if crashes:
        assert result["post_crash_seconds"] == 1
        assert result["post_crash_ops_sec"] > 0 and result["post_crash_zero_seconds"] == 0
    assert result["verified_replicas"] == replicas - len(crashes)
    assert result["in_flight"] == in_flight
    assert result["replica_delay_us"] == delay_us
    assert result["mean_injected_us"] >= delay_us
    if delay_us:
        assert result["delayed_frames"] > 0
    else:
        assert result["delayed_frames"] == result["mean_injected_us"] == 0
    assert 0 < result["acked_ops"] <= result["executed_batches"] * 100
    assert abs(result["acked_ops"] / duration - result["throughput_ops_sec"]) < 0.0001
    assert result["workload"] == "WORKLOAD_W" and result["client_threads"] == 2
    assert result["in_flight_per_thread"] * result["client_threads"] == in_flight
    assert result["executed_ops"] == result["executed_batches"] * 100
    assert result["client_frames_per_replica"] == result["executed_ops"] + result["partial_ops"]
    assert 0 <= result["partial_ops"] < 100
    assert result["mean_latency_ms"] > 0
    assert result["proposals"] > 0
    assert result["input_window_batches"] == 8
    assert result["real_proposals"] + result["empty_proposals"] == result["proposals"]
    for metric, count in (("pipeline_utilization_pct", "real_proposals"),
                          ("empty_proposal_pct", "empty_proposals")):
        assert abs(result[metric] - 100 * result[count] / result["proposals"]) < 1e-6
    if protocol == "shabdiz":
        assert result["catch_up"] == (catch_up == "on")
        assert result["pipeline"] == (pipeline == "on")
        if pipeline == "off":
            assert result["early_proposal_pct"] == 0
    else:
        assert result["pipeline"] is None and result["catch_up"] is None
    if protocol == "tetrabft":
        assert result["recovery"] == "suffix_view_change"
    # Proposal totals omit leaders killed before the final report.
    if not crashes and protocol == "tetrabft":
        assert result["real_proposals"] == result["executed_batches"]
        # One batch in flight forces three empty descendants per real block.
        assert result["proposals"] >= result["executed_batches"] + 3
        if in_flight == 100:
            assert result["proposals"] == 4 * result["executed_batches"]
            assert result["pipeline_utilization_pct"] == 25
    if not crashes and protocol.startswith("simple_it"):
        assert result["proposals"] == result["executed_batches"]
    print(f"Verified {result['verified_replicas']}/{replicas} replicas, catch_up={result['catch_up']}, {protocol}, pipeline={result['pipeline']}, "
          f"{in_flight} outstanding writes")


with tempfile.TemporaryDirectory() as directory:
    path = Path(directory) / "test.conf"
    run(path, 4, "shabdiz", "on", 400)
    run(path, 4, "shabdiz", "on", 100, delay_us=30000)
    run(path, 4, "shabdiz", "on", 100, delay_us=30000, diagnostics=True)
    run(path, 4, "shabdiz", "off", 400)
    run(path, 7, "shabdiz", "on", 100)
    run(path, 4, "forget_it", "off", 400)
    run(path, 4, "shabdiz", "on", 150)
    run(path, 4, "tetrabft", "on", 800, delay_us=5000)

    run(path, 4, "shabdiz", "on", 400, "off", (1,))
    run(path, 7, "shabdiz", "off", 400, "on", (1, 2))

    for protocol in ("tetrabft", "simple_it", "simple_it_bracha"):
        run(path, 4, protocol, "off", 100)
    run(path, 4, "pbft", "off", 100)
    for protocol in ("pbft_fixed", "pbft_rotating"):
        run(path, 4, protocol, "off", 400, crashes=(1,))
        run(path, 4, protocol, "off", 400, delay_us=5000)
    for protocol in ("forget_it", "tetrabft", "simple_it", "simple_it_bracha"):
        run(path, 4, protocol, "off", 400, crashes=(1,), delay_us=2000)
    for protocol in ("iths", "forget_it", "tetrabft", "pbft_rotating"):
        run(path, 4, protocol, "off", 400, crashes=(1,), skip=False)
    # The other protocols use the same delay on remote consensus deliveries.
    for protocol in ("shabdiz", "forget_it", "tetrabft", "simple_it", "simple_it_bracha"):
        run(path, 4, protocol, "on", 400, "off", delay_us=5000)
    valid = path.read_text()
    for protocol, flag in (("shabdiz", "invalid"), ("tetrabft", "on")):
        path.write_text(valid.replace("protocol shabdiz", f"protocol {protocol}") +
                        f"shabdiz_diagnostics {flag}\n")
        rejected = subprocess.run([ROOT / "build/bench", path, "client"], text=True,
                                  capture_output=True, timeout=3)
        assert rejected.returncode != 0 and "shabdiz_diagnostics" in rejected.stderr
    for bad_seed in (-1, 2**32, "invalid"):
        path.write_text(valid + f"workload_seed {bad_seed}\n")
        rejected = subprocess.run([ROOT / "build/bench", path, "client"], text=True,
                                  capture_output=True, timeout=3)
        assert rejected.returncode != 0 and "workload_seed" in rejected.stderr
    for bad_window in (0, -1, 1000001):
        path.write_text(valid + f"input_window_batches {bad_window}\n")
        rejected = subprocess.run([ROOT / "build/bench", path, "client"], text=True,
                                  capture_output=True, timeout=3)
        assert rejected.returncode != 0 and "input_window_batches" in rejected.stderr
    for bad_timeout in (0, 600001):
        path.write_text(valid.replace("protocol shabdiz", "protocol pbft_fixed") +
                        f"pbft_timeout_ms {bad_timeout}\n")
        rejected = subprocess.run([ROOT / "build/bench", path, "client"], text=True,
                                  capture_output=True, timeout=3)
        assert rejected.returncode != 0 and "pbft_timeout_ms" in rejected.stderr
    path.write_text(valid.replace("replica_delay_us 5000", "replica_delay_us -1"))
    rejected = subprocess.run([ROOT / "build/bench", path, "client"], text=True,
                              capture_output=True, timeout=3)
    assert rejected.returncode != 0 and "replica_delay_us" in rejected.stderr

    bad = valid.replace("batch_size 100", "batch_size 100\nin_flight 101")
    path.write_text(bad)
    rejected = subprocess.run([ROOT / "build/bench", path, "client"], text=True,
                              capture_output=True, timeout=3)
    assert rejected.returncode != 0 and "divisible by client_threads" in rejected.stderr
