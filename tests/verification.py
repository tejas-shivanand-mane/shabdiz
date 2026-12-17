"""Regression for a matching quorum arriving before the last PBFT backups."""
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts.keys import generate
from scripts.records import check
from scripts.studies import config, plan


def delayed_backups(folder):
    trial = plan("load", "gcp", sizes=[16], protocols=["pbft_fixed"],
                 loads=[(2, 2, 75)], start=0, end=3, duration=3, lead=1)[0]
    ids = list(range(1, 17))
    lagging = [2, 7, 14, 15]
    path = folder / "run.conf"
    path.write_text(config(trial, [f"127.0.65.{i}" for i in ids], ["127.0.65.17"]))
    generate(ids, folder / "keys", extra=1)
    jobs = {}
    try:
        for role in [*reversed(ids), "load-1", "client"]:
            with (folder / f"{role}.log").open("w") as log, (folder / f"{role}.json").open("w") as out:
                jobs[role] = subprocess.Popen(
                    [ROOT / "build/bench", path, str(role), folder / "keys"], stdout=out, stderr=log)
        client = jobs["client"]
        deadline = time.monotonic() + 15
        while "sec=2 " not in (folder / "client.log").read_text():
            assert client.poll() is None and time.monotonic() < deadline
            time.sleep(.02)
        # Suspend four backups just before the final batches. The client can
        # still drain its ACKs. No replica loses its TCP connections.
        time.sleep(.8)
        for node in lagging:
            jobs[node].send_signal(signal.SIGSTOP)
        assert jobs["load-1"].wait(timeout=10) == 0
        time.sleep(7)  # Beyond the old six-second quorum cutoff.
        assert client.poll() is None, "Coordinator stopped while backups were still verifying"
        for node in lagging:
            jobs[node].send_signal(signal.SIGCONT)
        assert client.wait(timeout=30) == 0
        for job in jobs.values():
            assert job.wait(timeout=5) == 0
        report = check(folder, trial)
        assert report["verified_replicas"] == 16
        print("All 16 replicas verified after four delayed backups")
    finally:
        for job in jobs.values():
            if job.poll() is None:
                job.kill()
            job.wait()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        delayed_backups(Path(tmp))
