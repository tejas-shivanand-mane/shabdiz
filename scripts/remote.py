"""Run one GCE role from the VM checkout and remove its trial keys on exit."""
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time


def main(role, start, crash, timeout):
    if start:
        with Path("build/gcp/run.conf").open("a") as stream:
            stream.write(f"start_unix_ms {start}\n")
    child = subprocess.Popen(["build/bench", "build/gcp/run.conf", role, "build/gcp/keys"])
    try:
        print("[BOOT]", role, file=sys.stderr, flush=True)
        if not crash:
            return child.wait(timeout=timeout)
        due = start / 1000 + crash
        if time.time() >= due:
            raise RuntimeError("Missed crash deadline")
        try:
            child.wait(timeout=max(0, due - time.time()))
        except subprocess.TimeoutExpired:
            child.kill()
            now = time.time_ns() // 1_000_000
            if child.wait() == -signal.SIGKILL:
                print(f"[CRASH] second={crash} replica={role} unix_ms={now}", file=sys.stderr, flush=True)
                return 0
        raise RuntimeError("Replica exited before the scheduled crash")
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()
        # The runner owns build/gcp. Each new trial receives only its role's fresh keys.
        shutil.rmtree("build/gcp/keys")


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], *map(int, sys.argv[2:])))
