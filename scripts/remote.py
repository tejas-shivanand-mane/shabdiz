"""Run one GCE role in a private trial directory and supervise its lifetime."""
from pathlib import Path
import signal
import subprocess
import sys
import time


def main(role, start, crash, timeout):
    if start:
        with Path("run.conf").open("a") as stream:
            stream.write(f"start_unix_ms {start}\n")
    child = subprocess.Popen(["../build/bench", "run.conf", role, "keys"])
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


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], *map(int, sys.argv[2:])))
