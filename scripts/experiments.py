"""Replace only the protocol and workload being run. Cloud access is opt-in."""
from datetime import datetime, timezone
import hashlib
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile

from .records import check, save, verify
from .results import planned_action, prepare_run, remaining_trials, results_folder, start_trial
from .studies import config, plan

ROOT = Path(__file__).resolve().parents[1]


def local_trial(t, folder):
    ips = [f"127.0.{i//250}.{i%250+1}" for i in range(t["replicas"])]
    extra = [f"127.1.{i//250}.{i%250+1}" for i in range(t["active_clients"]-1)]
    path = folder/"run.conf"
    path.write_text(config(t, ips, extra))
    args = [sys.executable, ROOT/"scripts/local.py", path]
    if t.get("crash_mode"):
        args.extend(["--crash-mode", t["crash_mode"]])
    if t["study"] == "communication" or t.get("crash_mode"):
        args.extend(["--replica-log-dir", folder])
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
    factors = []
    if "placement_id" in df:
        order = (df.placement_zones.iloc[0] if "placement_zones" in df
                 else [df.replica_zones.iloc[0][0], df.remote.iloc[0]])
        letters = dict(zip(order, "ABCD"))
        df["placement"] = df.replica_zones.map(
            lambda zs: " + ".join(f"{zs.count(z)} in {z}" for z in order))
        df["replica_ids"] = df.replica_zones.map(lambda zs: "".join(letters[z] for z in zs))
        print("Replica IDs by zone · " + " · ".join(f"{letter} = {z}" for z, letter in letters.items()))
        factors += ["placement_id", "replica_ids"]
    else:
        df["placement"] = df.replica_zones.map(
            lambda zs: " + ".join(f"{zs.count(z)} in {z}" for z in dict.fromkeys(zs)))
    if df.study.iloc[0] == "delay":
        df["delay_ms"] = df.replica_delay_us / 1000
        factors.append("delay_ms")
    df["delete_before"] = (-df.replicas.diff()).fillna(0).astype(int)
    df["client_pool"] = df.client_pool_zones.map(len)
    df["per_thread"] = df.in_flight // df.client_threads
    print("One fleet. Extra client VMs stay idle and billable between uses. "
          "All remaining VMs are deleted at the end.")
    return df[["trial","action", "replicas", "placement", *factors, "delete_before", "repeat", "mode", "client_pool",
               "active_clients", "threads_per_client", "per_thread", "in_flight",
               "max_async_per_client", "confirmations_required", "input_window_batches", "duration", "start", "end"]]


def preview(trials, results=None):
    import pandas as pd
    df = pd.DataFrame(trials)
    root = results_folder(results or ROOT / "results", trials[0]["platform"], trials[0]["study"])
    df["action"] = [planned_action(root, t) for t in trials]
    df["max_async_per_client"] = df.in_flight // df.active_clients
    df["confirmations_required"] = (df.replicas - 1) // 3 + 1
    total = (df.duration + df.lead).sum()
    print(f"{len(trials)} trials · {total/60:.1f} min of workload and scheduled lead, excluding setup")
    if trials[0]["platform"] == "gcp":
        print(f"Peak planned roles per placement: {df.replicas.max()} replicas + "
              f"{df.active_clients.max()} clients. Plans alone never contact GCP.")
        if "client_pool_zones" in df:
            result = size_preview(df)
            if trials[0]["study"] == "outstanding_four_regions":
                return result.rename(columns={"per_thread": "slots_per_thread"})
            return result
    if trials[0]["study"] in ("client_vms", "outstanding"):
        df["slots_per_thread"] = df.in_flight // df.client_threads
        return df[["trial", "action", "repeat", "mode", "replicas", "active_clients", "threads_per_client",
                   "slots_per_thread", "in_flight", "max_async_per_client", "confirmations_required",
                   "input_window_batches", "duration", "start", "end"]]
    return df[["trial","action","repeat","mode", *(["crash_mode"] if "crash_mode" in df else []), "replicas","active_clients","threads_per_client","in_flight",
               "max_async_per_client", "confirmations_required", "input_window_batches", "duration","start","end","read_percent","replica_delay_us","remote","events",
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


def run(study, platform="local", *, execute=False, resume=False, cloud=None, results=None, jobs=4, **options):
    if type(execute) is not bool:
        raise TypeError("Set execute to True or False")
    trials = plan(study, platform, **options)
    if type(resume) is not bool:
        raise TypeError("Set resume to True or False")
    if resume:
        root = results_folder(results or ROOT/"results", platform, study)
        trials = remaining_trials(root, trials, verify)
        if not trials:
            if execute:
                return root
            import pandas as pd
            return pd.DataFrame()
    if not execute:
        return preview(trials, results)
    root = results_folder(results or ROOT/"results", platform, study)
    if platform == "local":
        from contextlib import nullcontext
        subprocess.run(["make", f"-j{jobs}", "build/bench_failure" if study == "failure" else "build/bench"], cwd=ROOT, check=True)
        revision, modified, source_hash = local_source()
        work = prepare_run(root, trials)
        runner = nullcontext(local_trial)
    else:
        from .cloud import Fleet, archive_main
        runner = Fleet(root / "_run", **(cloud or {}))
        with tempfile.TemporaryDirectory() as tmp:
            archive = Path(tmp)/"source.tar.gz"
            revision, source_hash = archive_main(archive)
            work = prepare_run(root, trials)
            shutil.move(archive, work/"source.tar.gz")
            shutil.move(archive.with_name("main.bundle"), work/"main.bundle")
        modified = False
    save(work/"manifest.json", dict(study=study, platform=platform, trials=trials,
        created_utc=datetime.now(timezone.utc).isoformat(), revision=revision,
        modified=modified, source_sha256=source_hash, benchmark_version=12,
        deltas=[options.get("delta_ms", 1000), options.get("iths_delta_ms", 1000)]))
    with runner as launch:
        for t in trials:
            if platform == "gcp":
                # Keep any previous successful result until provisioning succeeds.
                roles = launch.placement(t)
            folder = start_trial(root, t, launch if platform == "gcp" else None)
            print(f"[{t['trial']}/{len(trials)}] {t['mode']} n={t['replicas']} clients={t['active_clients']} load={t['in_flight']}",
                  flush=True)
            try:
                if platform == "gcp":
                    launch(t, folder, roles)
                else:
                    launch(t, folder)
                result = check(folder, t)
                if platform == "local" and t.get("crash_mode"):
                    # Keep the CLI report consistent with the observed exit times.
                    save(folder / "client.json", result)
            except BaseException as e:
                save(folder/"failed.json", {"error":str(e), "kind":type(e).__name__})
                print(f"Failed trial saved in {folder}. Set resume=True to keep completed configurations.",
                      flush=True)
                raise
            print(f"  {result['throughput_ops_sec']:,.0f} ops/s · {result['mean_latency_ms']:.3f} ms"
                  f" · {result['verified_replicas']} verified", flush=True)
    return root
