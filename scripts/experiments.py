"""One replaceable results directory per platform and study. Cloud access is opt-in."""
from datetime import datetime, timezone
import hashlib
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile

from .records import check, save
from .studies import config, plan, require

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


def size_preview(df):
    """Show which VMs stay up, and the actual client load of each protocol."""
    df = df.copy()
    df["placement"] = df.replica_zones.map(
        lambda zs: " + ".join(f"{zs.count(z)} in {z}" for z in dict.fromkeys(zs)))
    df["delete_before"] = (-df.replicas.diff()).fillna(0).astype(int)
    df["client_pool"] = df.client_pool_zones.map(len)
    df["per_thread"] = df.in_flight // df.client_threads
    print("One fleet. Extra client VMs stay idle and billable between uses. "
          "All remaining VMs are deleted at the end.")
    return df[["trial", "replicas", "placement", "delete_before", "repeat", "mode", "client_pool",
               "active_clients", "threads_per_client", "per_thread", "in_flight", "duration", "start", "end"]]


def preview(trials):
    import pandas as pd
    df = pd.DataFrame(trials)
    total = (df.duration + df.lead).sum()
    print(f"{len(trials)} trials · {total/60:.1f} min of workload and scheduled lead, excluding setup")
    if trials[0]["platform"] == "gcp":
        print(f"Peak planned roles per placement: {df.replicas.max()} replicas + "
              f"{df.active_clients.max()} clients. Plans alone never contact GCP.")
        if "client_pool_zones" in df:
            return size_preview(df)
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


def results_folder(results, platform, study):
    require(platform in ("local", "gcp") and re.fullmatch(r"[a-z][a-z0-9_]*", study),
            "Invalid results path")
    root = Path(results).expanduser().resolve() / platform / study
    if root.parent.is_symlink() or root.is_symlink() or root.is_mount():
        raise ValueError(f"Cannot clear a linked or mounted results directory: {root}")
    return root


def reset_results(results, platform, study):
    """Clear only this experiment's output before the first trial."""
    root = results_folder(results, platform, study)
    if root.exists():
        shutil.rmtree(root)
    root.mkdir(parents=True)
    print("Results", root, flush=True)
    return root


def run(study, platform="local", *, execute=False, cloud=None, results=None, jobs=4, **options):
    if type(execute) is not bool:
        raise TypeError("Set execute to True or False")
    trials = plan(study, platform, **options)
    if not execute:
        return preview(trials)
    results = results or ROOT/"results"
    if platform == "local":
        from contextlib import nullcontext
        subprocess.run(["make",f"-j{jobs}"], cwd=ROOT, check=True)
        revision, modified, source_hash = local_source()
        root = reset_results(results, platform, study)
        runner = nullcontext(local_trial)
    else:
        from .cloud import Fleet, archive_main
        runner = Fleet(results_folder(results, platform, study), **(cloud or {}))
        with tempfile.TemporaryDirectory() as tmp:
            archive = Path(tmp)/"source.tar.gz"
            revision, source_hash = archive_main(archive)
            root = reset_results(results, platform, study)
            shutil.move(archive, root/"source.tar.gz")
            shutil.move(archive.with_name("main.bundle"), root/"main.bundle")
        modified = False
    save(root/"manifest.json", dict(study=study, platform=platform, trials=trials,
        created_utc=datetime.now(timezone.utc).isoformat(), revision=revision,
        modified=modified, source_sha256=source_hash, benchmark_version=9))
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
