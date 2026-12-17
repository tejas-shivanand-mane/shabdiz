"""One immutable session directory per run. Cloud access is opt-in."""
from datetime import datetime, timezone
import hashlib
import os
from pathlib import Path
import signal
import subprocess
import sys

from .records import check, save
from .studies import config, plan

ROOT = Path(__file__).resolve().parents[1]


def local_trial(t, folder):
    ips = [f"127.0.{i//250}.{i%250+1}" for i in range(t["replicas"])]
    extra = [f"127.1.{i//250}.{i%250+1}" for i in range(t["active_clients"]-1)]
    path = folder/"run.conf"
    path.write_text(config(t, ips, extra))
    args = [sys.executable, ROOT/"scripts/local.py", path]
    for second, node in t["events"]:
        args.extend(["--crash",f"{node}@{second}"])
    with (folder/"client.json").open("w") as out, (folder/"local.log").open("w") as log:
        with subprocess.Popen(args, stdout=out, stderr=log, start_new_session=True) as proc:
            try:
                rc = proc.wait(timeout=t["duration"]+t["lead"]+210)
            except BaseException:
                os.killpg(proc.pid, signal.SIGTERM)
                raise
            if rc:
                raise RuntimeError(f"Trial failed. Inspect {folder/'local.log'}")


def preview(trials):
    import pandas as pd
    df = pd.DataFrame(trials)
    total = (df.duration + df.lead).sum()
    print(f"{len(trials)} trials · {total/60:.1f} min of workload and scheduled lead, excluding setup")
    if trials[0]["platform"] == "gcp":
        print(f"Peak planned roles per placement: {df.replicas.max()} replicas + "
              f"{df.active_clients.max()} clients. Plans alone never contact GCP.")
    return df[["trial","repeat","mode","replicas","active_clients","threads_per_client","in_flight",
               "duration","start","end","read_percent","replica_delay_us","remote","events",
               "collection_rounds","memory_scenario"]]


def local_source():
    def git(*args):
        return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()
    revision = git("rev-parse", "HEAD")
    dirty = git("status","--porcelain","--","src","Makefile","scripts")
    paths = [ROOT/"Makefile", *sorted((ROOT/"src").rglob("*")), *sorted((ROOT/"scripts").glob("*.py"))]
    h = hashlib.sha256()
    for p in paths:
        if p.is_file():
            h.update(str(p.relative_to(ROOT)).encode()+b"\0"+p.read_bytes())
    return revision, bool(dirty), h.hexdigest()


def run(study, platform="local", *, execute=False, cloud=None, results=None, jobs=4, **options):
    if type(execute) is not bool:
        raise TypeError("Set execute to True or False")
    trials = plan(study, platform, **options)
    if not execute:
        return preview(trials)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S-%f")
    root = Path(results or ROOT/"results").expanduser().resolve()/platform/study/stamp
    root.mkdir(parents=True)
    print("Session", root, flush=True)
    if platform == "local":
        from contextlib import nullcontext
        revision, modified, source_hash = local_source()
        runner = nullcontext(local_trial)
    else:
        from .cloud import Fleet, archive_main
        runner = Fleet(root, **(cloud or {}))
        revision, source_hash = archive_main(root/"source.tar.gz")
        modified = False
    save(root/"manifest.json", dict(study=study, platform=platform, trials=trials,
        revision=revision, modified=modified, source_sha256=source_hash, benchmark_version=9))
    if platform == "local":
        subprocess.run(["make",f"-j{jobs}"], cwd=ROOT, check=True)
    with runner as launch:
        for t in trials:
            folder = root/f"trial-{t['trial']:04d}"
            folder.mkdir()
            save(folder/"plan.json", t)
            print(f"[{t['trial']}/{len(trials)}] {t['mode']} n={t['replicas']} load={t['in_flight']}",
                  flush=True)
            try:
                launch(t, folder)
                result = check(folder, t)
            except BaseException as e:
                save(folder/"failed.json", {"error":str(e), "kind":type(e).__name__})
                raise
            print(f"  {result['throughput_ops_sec']:,.0f} ACK/s · {result['mean_latency_ms']:.3f} ms"
                  f" · {result['verified_replicas']} verified", flush=True)
    return root
