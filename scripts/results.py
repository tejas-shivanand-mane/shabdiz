"""Stable result folders shared by the runners and offline analysis."""
import hashlib
import json
from pathlib import Path
import re
import shutil

from .records import save
from .studies import require


def case_path(t):
    """A selection keeps its name when protocol order, client pool or repeats change."""
    mode = t["mode"]
    total = t["in_flight"]
    clients, threads = t["active_clients"], t["threads_per_client"]
    name = f"n{t['replicas']}_load{total}_{clients}x{threads}x{total // t['client_threads']}"
    study = t["study"]
    if study == "reads":
        name += f"_reads{t['read_percent']}"
    if study in ("pipeline", "delay") or t["replica_delay_us"]:
        name += f"_delay{t['replica_delay_us']}us"
    if study.startswith("collection_"):
        name += f"_rounds{t['collection_rounds']}_after{t['collect_after_seconds']}"
    if study == "memory":
        name += f"_{t['memory_scenario']}_node{t['measured_replica']}"
    if t["events"]:
        schedule = "-".join(f"{node}at{sec}" for sec, node in sorted(t["events"]))
        name += "_crash" + (schedule if len(schedule) <= 48 else hashlib.sha256(schedule.encode()).hexdigest()[:16])
        if t.get("crash_mode"):
            name += "_" + t["crash_mode"]
    if t["platform"] == "gcp":
        zones = t["replica_zones"]
        name += "_" + "_".join(t.get("placement_zones", zones[:1]))
        if t["remote"]:
            name += "_" + t["remote"]
        if "placement_id" in t:
            name += "_" + t["placement_id"]
        custom = len(set(zones)) > 1 and not t["remote"] and "placement_zones" not in t
        if custom or t["client_zones"] != [zones[0]] * clients:
            layout = json.dumps([zones, t["client_zones"]])
            name += "_layout" + hashlib.sha256(layout.encode()).hexdigest()[:16]
    require(re.fullmatch(r"[a-z][a-z0-9_]*", mode) and re.fullmatch(r"[a-zA-Z0-9_-]+", name),
            "Invalid result folder name")
    return Path(mode) / name


def results_folder(results, platform, study):
    require(platform in ("local", "gcp") and re.fullmatch(r"[a-z][a-z0-9_]*", study),
            "Invalid results path")
    root = Path(results).expanduser().resolve() / platform / study
    check_directory(root.parent)
    check_directory(root)
    return root


def check_directory(path):
    if path.is_symlink() or path.is_mount() or (path.exists() and not path.is_dir()):
        raise ValueError(f"Expected an ordinary results directory at {path}")


def planned_action(root, t):
    case = root / case_path(t)
    if not case.exists():
        return "new"
    folder = case / f"repeat-{t['repeat']:02d}"
    if (folder / "failed.json").exists() or not (folder / "verified.json").is_file():
        return "retry" if folder.exists() else "new"
    return "replace"


def remaining_trials(root, trials, verify):
    """Skip complete matching configurations, keeping repetitions on one build."""
    def settings(t):
        # A resumed sweep can change trial order and the idle client pool.
        return json.dumps({k: v for k, v in t.items() if k not in ("trial", "client_pool_zones", "crash_clock")},
                          sort_keys=True)

    pending = set()
    for t in trials:
        case = root / case_path(t)
        if case in pending:
            continue
        if planned_action(root, t) != "replace":
            pending.add(case)
            continue
        folder = case / f"repeat-{t['repeat']:02d}"
        old = json.loads((folder / "plan.json").read_text())
        manifest = json.loads((case / "manifest.json").read_text())
        require(old == manifest["trials"][t["repeat"] - 1] and settings(old) == settings(t),
                f"Saved settings differ at {case}. Select that case with resume off to replace it.")
        verify(folder, old)

    remaining = [dict(t) for t in trials if root / case_path(t) in pending]
    for i, t in enumerate(remaining, 1):
        t["trial"] = i
    if remaining and "client_pool_zones" in remaining[0]:
        pool = max((t["client_zones"] for t in remaining), key=len)
        for t in remaining:
            t["client_pool_zones"] = pool
    print(f"Resume kept {len(trials) - len(remaining)} verified trials. {len(remaining)} trials remain.")
    return remaining


def prepare_run(root, trials):
    # Validate every destination before changing the latest run's working files.
    seen = set()
    for t in trials:
        case = root / case_path(t)
        check_directory(case.parent)
        check_directory(case)
        key = (case, t["repeat"])
        require(key not in seen, f"Duplicate result {case}, repeat {t['repeat']}")
        seen.add(key)
    work = root / "_run"
    check_directory(root / "analysis")
    check_directory(work)
    if work.exists():
        shutil.rmtree(work)
    work.mkdir(parents=True)
    print("Results", root, flush=True)
    return work


def start_trial(root, t, fleet=None):
    # Reset one combination just before its first repetition, never the whole sweep.
    case = root / case_path(t)
    check_directory(case.parent)
    check_directory(case)
    if t["trial"] == 1 and (root / "analysis").exists():
        # Aggregate plots can include the case about to be replaced.
        check_directory(root / "analysis")
        shutil.rmtree(root / "analysis")
    if t["repeat"] == 1:
        run = json.loads((root / "_run/manifest.json").read_text())
        run["trials"] = [item for item in run["trials"] if root / case_path(item) == case]
        if fleet is not None:
            run["environment"] = dict(project=fleet.project, image=fleet.image, image_project=fleet.image_project,
                                      machine=fleet.machine, client_machine=fleet.client_machine,
                                      disk_gb=fleet.disk, network=fleet.network)
        if case.exists():
            shutil.rmtree(case)
        case.mkdir(parents=True)
        save(case / "manifest.json", run)
    folder = case / f"repeat-{t['repeat']:02d}"
    folder.mkdir()
    save(folder / "plan.json", t)
    return folder


def has_results(root):
    return (root / "manifest.json").is_file() or any(root.glob("*/*/manifest.json"))


def comparison_key(manifest, t, *, include_source=True):
    # Keep study axes (e.g. size, load, remote collection zone) in the same plot.
    controls = ("batch_size", "duration", "start", "end", "lead", "events", "hints", "catch_up",
                "iths_rotate", "pbft_timeout_ms", "collect_after_seconds",
                "measured_replica", "window_start", "window_period", "window_length")
    zones, clients = t["replica_zones"], t["client_zones"]
    if t["study"] == "collection_latency":
        zones = zones[:1]
    elif t["study"] in ("size_four_regions", "outstanding_four_regions"):
        zones = t["placement_zones"]
    elif t["study"] == "size_two_regions":
        zones = [zones[0], t["remote"]]  # A contiguous layout can start with two IDs in zone A.
    elif len(set(zones)) == 1:
        zones = zones[:1]
    if len(set(clients)) == 1:
        clients = clients[:1]
    source = [manifest["revision"], manifest["source_sha256"]] if include_source else []
    return json.dumps([*source, manifest["benchmark_version"], manifest["modified"],
                       manifest.get("environment"), manifest.get("deltas"), zones, clients,
                       t.get("input_window_batches"), [t[k] for k in controls]], sort_keys=True)


def result_groups(root, platform, study):
    """Read saved cases independently of the most recently selected protocols."""
    paths = sorted(root.glob("*/*/manifest.json"))
    if not paths and not (root / "_run").exists():
        # Archived version 9 sweeps used one manifest with numbered trial folders.
        print("Warning: archived version 9 results used the legacy three-key workload.")
        return [json.loads((root / "manifest.json").read_text())]
    groups = {}
    saved = []
    layouts = {}
    versions = set()
    for path in paths:
        case = path.parent
        # Skip obsolete window-suffixed folders so a rerun cannot count twice.
        if re.search(r"_iw[0-9]+$", case.name):
            continue
        data = json.loads(path.read_text())
        require(data["platform"] == platform and data["study"] == study and
                data["benchmark_version"] in (9, 10, 11, 12) and data["trials"], f"Unexpected manifest at {case}")
        if study == "failure" and "crash_mode" not in data["trials"][0]:
            print("Excluded earlier time-only failure study", case)
            continue
        version = data["benchmark_version"]
        versions.add(version)
        require(all(("workload_seed" in t) == (version >= 10) and
                    ("batching" in t) == (version >= 11) and
                    ("client_delivery" in t) == (version >= 12) for t in data["trials"]),
                f"Workload version differs from plan at {case}")
        for rep, t in enumerate(data["trials"], 1):
            require(case == root / case_path(t) and t["repeat"] == rep, f"Plan differs at {case}")
            folder = case / f"repeat-{rep:02d}"
            if (folder / "failed.json").exists() or not (folder / "verified.json").is_file():
                print("Excluded failed or incomplete trial", folder)
                continue
            key = comparison_key(data, t)
            layout = (t["active_clients"], t["threads_per_client"])
            layouts.setdefault((key, t["in_flight"]), set()).add(layout)
            saved.append((key, layout, data, t, folder))
    if versions and max(versions) < 12:
        print("Legacy single-ACK results. Rerun with benchmark 12 to measure f+1 confirmations.")
    for key, layout, data, t, folder in saved:
        if data["benchmark_version"] < max(versions):
            print("Excluded older benchmark version", folder)
            continue
        # Calibration and size plots distinguish layouts explicitly.
        if study not in ("client_vms", "outstanding", "outstanding_four_regions", "size", "size_two_regions", "size_four_regions") and len(layouts[key, t["in_flight"]]) > 1:
            key = (key, layout)
        group = groups.setdefault(key, dict(data, trials=[], folders=[], run_dates=[]))
        group["trials"].append(t)
        group["folders"].append(folder)
        group["run_dates"].append(data["created_utc"])
    if not groups:
        print("No verified trials in", root)
    return list(groups.values())
