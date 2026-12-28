"""Run every notebook cell offline and check its plan against the CLI implementation."""

import ast
from contextlib import redirect_stdout
from io import StringIO
import json
import os
import re
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ.setdefault("MPLBACKEND", "Agg")
from scripts.studies import BASELINES, GCP, LOCAL, config, plan, settings
from scripts.cloud import Fleet
from scripts.results import case_path, remaining_trials, result_groups


def cells(filename):
    book = json.loads((ROOT / filename).read_text())
    assert book["nbformat"] == 4
    assert len({c["id"] for c in book["cells"]}) == len(book["cells"])
    for cell in book["cells"]:
        if cell["cell_type"] != "code":
            continue
        source = "".join(cell["source"])
        assert "scripts/" not in source and "sys.path" not in source
        for node in ast.walk(ast.parse(source)):
            if isinstance(node, ast.ImportFrom):
                assert node.level == 0 and node.module.split(".")[0] != "scripts"
            if isinstance(node, ast.Import):
                assert all(name.name.split(".")[0] != "scripts" for name in node.names)
        # Saved interactive runs can have execution enabled and customized loads.
        # Exercise the checked-in cells with reproducible, offline study defaults.
        if filename == "RunGCP.ipynb" and cell["outputs"]:
            study = next(line.split('"')[1] for line in source.splitlines() if line.startswith("STUDY = "))
            # Also preview and validate the saved plan before testing the reference options.
            saved = offline(source.replace("EXECUTE = True", "EXECUTE = False", 1)
                                  .replace("RESUME = True", "RESUME = False", 1))
            assert saved["trials"] == plan(study, "gcp", **saved["OPTIONS"])
            opts = settings(study, "gcp")
            opts.setdefault("end", opts["duration"])
            source = source.replace("# ---- Run this cell ----",
                                    f"EXECUTE = RESUME = False\nOPTIONS = {opts!r}\n# ---- Run this cell ----")
        yield source


def offline(source):
    # A new namespace per cell catches dependencies on earlier cells.
    namespace = {}
    with patch("subprocess.Popen", side_effect=AssertionError("Unexpected subprocess")):
        with redirect_stdout(StringIO()):
            exec(source, namespace)
    return namespace


def check_local_study(study, state, analysis):
    # The kernel starts in an empty directory. A missing source must never trigger a download.
    assert "PIN" not in state and "AUTO_FETCH" not in state
    with patch("subprocess.Popen", side_effect=AssertionError("Unexpected subprocess")):
        try:
            state["benchmark_source"]()
        except FileNotFoundError as exc:
            assert "REPO" in str(exc)
        else:
            raise AssertionError("Accepted a directory without local source")
        with patch.dict(state, REPO=ROOT):
            assert state["benchmark_source"]() == ROOT

    trials = state["trials"]
    if study == "delay":
        check_delay(state, analysis)
        return
    if study == "communication":
        assert all(t["replicas"] == 10 and t["in_flight"] == 300 for t in trials)
        return
    assert all(t["replicas"] == 4 for t in trials)
    assert state["TIMELINE"] == analysis["TIMELINE"]
    if study in ("throughput", "failure"):
        assert state["TIMELINE"]
        if study == "failure":
            assert [t["mode"] for t in trials if t["crash_mode"] == "leader"] == BASELINES
            assert [t["mode"] for t in trials if t["crash_mode"] == "non_leader"] == [
                m for m in BASELINES if m not in ("iths", "pbft_fixed")]
        else:
            assert [t["mode"] for t in trials] == BASELINES
        for t in trials:
            assert t["events"] == ([(12, 1)] if study == "failure" else [])
            assert (t["in_flight"], t["start"], t["end"]) == (400, 2, 23)
    elif study == "collection_rounds":
        assert {t["mode"] for t in trials} == {"shabdiz"}
        assert {t["collection_rounds"] for t in trials} == {0, 5, 50, 100, 300}
    elif study == "memory":
        assert {t["mode"] for t in trials} == {"shabdiz"}
        assert len({t["memory_scenario"] for t in trials}) == 4
    else:
        assert study == "pipeline" and len(trials) == 18
        assert {t["replica_delay_us"] for t in trials} == {0, 5000, 10000}
        for a, b in zip(trials[::2], trials[1::2], strict=True):
            assert {a["mode"], b["mode"]} == {"shabdiz", "shabdiz_off"}
            assert a["pipeline"] != b["pipeline"]
            for key in a.keys() - {"mode", "pipeline", "trial"}:
                assert a[key] == b[key], key
        check_pipeline_math(trials, analysis)


def check_gcp_source(state):
    # Even inside a checkout, a failed fetch must stop the run before provisioning.
    assert "PIN" not in state and "AUTO_FETCH" not in state
    assert state["REPO_URL"] == "https://github.com/tejas-shivanand-mane/shabdiz.git"
    original = Path.cwd()
    try:
        os.chdir(ROOT)
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.dict(state, RESULTS=tmp),
            patch("shutil.which", return_value="gcloud"),
            patch("subprocess.run", side_effect=OSError("offline")) as fetch,
            patch("subprocess.Popen", side_effect=AssertionError("Unexpected subprocess")),
            redirect_stdout(StringIO()),
        ):
            previous = Path(tmp) / "gcp" / state["STUDY"] / "manifest.json"
            previous.parent.mkdir(parents=True)
            previous.write_text("previous run")
            try:
                state["run_study"](state["trials"])
            except OSError as exc:
                assert str(exc) == "offline"
            else:
                raise AssertionError("A GCP run continued after a failed fetch")
            fetch.assert_called_once()
            assert previous.read_text() == "previous run"
            args = fetch.call_args.args[0]
            assert args[:2] == ["git", "clone"] and state["REPO_URL"] in args
            assert args[args.index("--branch") + 1] == "main"
            assert fetch.call_args.kwargs["check"]
    finally:
        os.chdir(original)


def check_apt_locks(fleet_class):
    # Exercise the actual remote shell fragment without sudo, delays or GCE.
    with tempfile.TemporaryDirectory() as tmp, patch("shutil.which", return_value="gcloud"):
        fleet = fleet_class(Path(tmp), project="mock", repo_dir=tmp)
        fleet.revision = "a" * 40
        script = fleet.checkout_commands()[1].split('test "$(git branch', 1)[0]
        fleet.install = False
        assert "apt-get" not in fleet.checkout_commands()[1]
        stub = """
sleep() { test "$1" = 5 && echo wait; }
sudo() {
    case "$*" in
        *"apt-get update") step=update ;;
        *"apt-get install -y git g++ make libasio-dev libssl-dev python3") step=install ;;
        *) return 99 ;;
    esac
    echo "$step"
    case "$mode" in
        denied) echo "E: Could not open lock file (13: Permission denied)" >&2; return 100 ;;
        busy) echo "E: Could not get lock /var/lib/apt/lists/lock. It is held by process 1311 (apt-get)" >&2; return 100 ;;
    esac
    if [ ! -f "$step" ]; then
        touch "$step"
        if [ "$step" = update ]; then
            echo "E: Could not get lock /var/lib/apt/lists/lock. It is held by process 1311 (apt-get)" >&2
            echo "E: Unable to lock directory /var/lib/apt/lists/" >&2
        else
            echo "E: Could not get lock /var/lib/dpkg/lock-frontend - open (11: Resource temporarily unavailable)" >&2
        fi
        return 100
    fi
}
"""
        for mode, code, waits in (("transient", 0, 2), ("denied", 100, 0), ("busy", 100, 60)):
            run = subprocess.run(["sh", "-c", stub + f"mode={mode}\n" + script], cwd=tmp,
                                 capture_output=True, text=True, timeout=10)
            assert run.returncode == code, run.stderr
            assert run.stdout.splitlines().count("wait") == waits
            if code:
                assert "install" not in run.stderr
            else:
                assert run.stdout.splitlines() == ["wait", "update", "wait", "install"]


def check_gcp_commands(fleet_class):
    check_apt_locks(fleet_class)
    # Exercise the actual gcloud argument lists, including the command that failed on GCE.
    def reply(value=None):
        return subprocess.CompletedProcess([], 0, json.dumps(value))

    with tempfile.TemporaryDirectory() as tmp, patch("shutil.which", return_value="gcloud"), \
            patch("subprocess.run") as run, redirect_stdout(StringIO()):
        (Path(tmp) / "manifest.json").write_text(json.dumps({"revision": "a" * 40}))
        (Path(tmp) / "main.bundle").touch()
        for iap in (False, True):
            run.reset_mock()
            fleet = fleet_class(Path(tmp), project="mock", image_project="images", iap=iap)
            assert (fleet.workers, fleet.disk) == (48, 20)
            vm = dict(name="test-vm", zone="us-central1-c", machine="e2-standard-2", state="planned")
            fleet.fleet["1"] = vm
            info = reply(dict(labels={"shabdiz-run": fleet.uid}, machineType=vm["machine"],
                              networkInterfaces=[dict(networkIP="10.0.0.1")]))
            run.side_effect = [reply({"name": "test-image"}), reply(), info, reply(), reply(),
                               reply(), reply(), info, reply()]
            with fleet:
                fleet.provision(vm)
                assert vm["state"] == "built"
            assert vm["state"] == "deleted"
            commands = [call.args[0] for call in run.call_args_list]
            image, create, inspect, ssh, prepare, upload, build, recheck, delete = commands
            for cmd in commands:
                assert cmd[:2] == ["gcloud", "compute"] and cmd[-1] == "--quiet"
                if cmd is not image:
                    assert cmd[-3:-1] == ["--project", "mock"]
                    assert cmd[cmd.index("--zone") + 1] == vm["zone"]
            assert image[2:5] == ["images", "describe-from-family", fleet.family]
            assert image[-3:-1] == ["--project", "images"]
            assert create[2:5] == ["instances", "create", vm["name"]]
            assert create[create.index("--boot-disk-size") + 1] == "20GB"
            assert "--no-service-account" in create and "--no-scopes" in create
            for key, value in [("--image", "test-image"), ("--image-project", "images"),
                               ("--network", fleet.network), ("--machine-type", vm["machine"]),
                               ("--labels", "shabdiz-run=" + fleet.uid)]:
                assert create[create.index(key) + 1] == value
            assert inspect == recheck and inspect[2:5] == ["instances", "describe", vm["name"]]
            target = f"{fleet.user}@{vm['name']}"
            for cmd in (ssh, prepare, upload, build):
                assert ("--tunnel-through-iap" in cmd) == iap
            for cmd in (ssh, prepare, build):
                assert cmd[2:4] == ["ssh", target] and "--command" in cmd
            assert fleet.repo_dir == "/home/tejas/shabdiz"
            assert upload[2:5] == ["scp", str(fleet.bundle), f"{target}:{fleet.repo_dir}/build/gcp/"]
            assert "cd " + fleet.repo_dir in prepare[prepare.index("--command") + 1]
            script = build[build.index("--command") + 1]
            assert "git merge --ff-only" in script and "make -B" in script and fleet.revision in script
            assert vm["revision"] == fleet.revision
            assert delete[2:5] == ["instances", "delete", vm["name"]]

        # An SSH exit code alone hides the failure in the redirected role log.
        def fail_role(*args, **kwargs):
            print("[BOOT] 2\n2: Stopped before verification", file=kwargs["stderr"])
            raise subprocess.CalledProcessError(1, args[0])

        run.side_effect = fail_role
        folder = Path(tmp) / "trial-0027"
        folder.mkdir()
        (folder / "client.log").write_text("Verification timed out waiting for replicas 2,7,14,15\n")
        fleet.fleet["2"] = vm
        try:
            fleet.run_role(folder, "2", "run replica", 60)
        except RuntimeError as exc:
            assert isinstance(exc.__cause__, subprocess.CalledProcessError)
            assert all(s in str(exc) for s in ["trial-0027", "2.log", "Stopped before verification",
                                               "client.log", "2,7,14,15"])
        else:
            raise AssertionError("Replica failure was suppressed")
        del fleet.fleet["2"]

        # A rejected create should surface the original error, even if a VM in
        # another zone happens to have the same name.
        run.reset_mock()
        error = subprocess.CalledProcessError(1, ["gcloud", "compute", "instances", "create"])
        run.side_effect = [reply({"name": "test-image"}), error,
                           reply([{"name": vm["name"], "zone": "zones/us-west1-b"}])]
        fleet.fleet["1"] = vm
        try:
            with fleet:
                fleet.provision(vm)
        except subprocess.CalledProcessError as exc:
            assert exc is error
        else:
            raise AssertionError("Creation failure was suppressed")
        assert run.call_count == 3 and run.call_args.args[0][2:4] == ["instances", "list"]
        assert vm["state"] == "not_found"

        # Listing can never authorize deleting a VM owned by another run.
        run.reset_mock()
        vm["state"] = "create_failed"
        fleet.fleet["1"] = vm
        run.side_effect = [reply([dict(vm, zone="zones/" + vm["zone"])]),
                           reply({"labels": {"shabdiz-run": "another-run"}})]
        try:
            fleet.__exit__(None, None, None)
        except RuntimeError as exc:
            assert "ownership mismatch" in str(exc)
        else:
            raise AssertionError("Accepted another run's VM")
        assert run.call_count == 2 and run.call_args.args[0][2:4] == ["instances", "describe"]


def check_layouts(state, analysis):
    """Change ID order on the same fleet and isolate layouts in the saved statistics."""
    import pandas as pd

    options = dict(protocols=["shabdiz", "tetrabft"], sizes=[4, 49, 7, 31, 16],
                   placements=["alternating", "contiguous", "randomized"],
                   placement_seed=17, repeats=2)
    trials = state["plan"]({**state["OPTIONS"], **options})
    assert trials == plan("size_four_regions", "gcp", **options)
    assert len(set(map(case_path, trials))) == 30
    first = trials[0]
    zones = ["us-central1-c", "us-west1-b", "us-east1-b", "us-east4-a"]
    assert first["placement_zones"] == zones
    assert state["plan"](dict(state["OPTIONS"], regions=zones)) == state["trials"]
    for invalid in (zones[:2], zones[:3] + ["us-east1-d"], zones + ["us-east5-a"]):
        try:
            state["plan"](dict(state["OPTIONS"], regions=invalid))
        except ValueError:
            continue
        raise AssertionError("Expected four distinct regions")
    other = state["plan"](dict(state["OPTIONS"], regions=zones[:3]+["us-west2-a"]))[0]
    assert state["case_path"](other) == analysis["case_path"](other) == case_path(other)
    assert case_path(other) != case_path(state["trials"][0])
    randomized = next(t for t in trials if t["placement_strategy"] == "randomized")
    different = state["plan"](dict(state["OPTIONS"], sizes=[49], placements=["randomized"], placement_seed=18))[0]
    assert case_path(randomized) != case_path(different)
    assert randomized["replica_zones"] != different["replica_zones"]
    with redirect_stdout(StringIO()):
        preview = state["preview"](trials)
    assert list(preview.delete_before[preview.delete_before > 0]) == [18, 15, 9, 3]
    assert list(preview.replica_ids[:3]) == ["ABCD" * 12 + "A"] * 2 + ["A" * 13 + "B" * 12 + "C" * 12 + "D" * 12]
    for cls in (state["Fleet"], Fleet):
        with tempfile.TemporaryDirectory() as tmp, patch("shutil.which", return_value="gcloud"), redirect_stdout(StringIO()):
            fleet = cls(Path(tmp), project="mock")
            fleet.image, fleet.revision = "mock", "a" * 40
            fleet.provision = lambda vm: vm.update(state="built")
            fleet.remove = lambda vm: vm.update(state="deleted")
            assignments = {}
            for t in trials:
                n = t["replicas"]
                hosts = fleet.trial_hosts(t, fleet.placement(t))
                assert len(fleet.history) == 53 and len(fleet.fleet) == n + 4
                assert len({vm["name"] for vm in hosts.values()}) == n + 4
                assert hosts["1"]["name"] == fleet.history[0]["name"]
                assert hosts["client"]["name"] == fleet.history[49]["name"]
                ordered = [hosts[str(i)] for i in range(1, n + 1)]
                assert [vm["zone"] for vm in ordered] == t["replica_zones"]
                assert [t["replica_zones"].count(z) for z in zones] == [
                    n // 4 + int(i < n % 4) for i in range(4)]
                names = [vm["name"] for vm in ordered]
                assert assignments.setdefault((n, t["placement_id"]), names) == names
            # Reject a changed zone, a reused VM or injected delay during execution and analysis.
            sample = dict(delayed_frames=0, mean_injected_us=0)
            host_file = Path(tmp) / "hosts.json"
            for verify in (state["verify_placement"], analysis["verify_placement"]):
                host_file.write_text(json.dumps(hosts))
                verify(Path(tmp), t, sample)
                for bad_hosts, report in [
                    ({**hosts, "1": dict(hosts["1"], zone=zones[1])}, sample),
                    ({**hosts, "client": dict(hosts["client"], name=hosts["1"]["name"])}, sample),
                    (hosts, dict(sample, delayed_frames=1)),
                ]:
                    host_file.write_text(json.dumps(bad_hosts))
                    try:
                        verify(Path(tmp), t, report)
                    except ValueError:
                        continue
                    raise AssertionError("Accepted a mismatched four-region run")
            fleet.__exit__(None, None, None)
            assert all(vm["state"] == "deleted" for vm in fleet.history)

    rows = []
    for t in trials:
        row = dict(t, **analysis["size_fields"](t), analysis_start=t["start"], analysis_end=t["end"],
                   delay_ms=0, throughput_ops_sec=100, mean_latency_ms=2)
        row["series"] = analysis["label"](row, False)
        rows.append(row)
    data = pd.DataFrame(rows)
    summary = analysis["summarize"](data)
    assert len(summary) == 30 and all(summary.repeats == 2)
    data["catch_up"] = data.catch_up.astype(object)
    data.loc[data["mode"] == "tetrabft", "catch_up"] = None  # Actual client.json for baselines.
    assert len(analysis["paired"](data)) == 30
    # Even a coincidentally identical mapping must not pair two different treatments.
    data.loc[data["mode"] == "tetrabft", "placement_id"] += "_other"
    assert analysis["paired"](data).empty
    with tempfile.TemporaryDirectory() as tmp, patch.dict(analysis, FORMATS=("png",)), redirect_stdout(StringIO()):
        frames = dict(trials=pd.DataFrame(rows), summary=summary, seconds=pd.DataFrame())
        analysis["write_report"](Path(tmp), frames, None, None, False, False, {})
        for placement in ("alternating", "contiguous", "randomized_seed17"):
            assert (Path(tmp) / placement / "throughput_ops_sec.png").exists()

    # One size gives a direct protocol comparison in the requested order.
    figures = []
    points = summary[(summary.replicas == 16) & (summary.placement_id == "randomized_seed17")]
    with patch.dict(analysis, FORMATS=(), PROTOCOLS=["tetrabft", "shabdiz"], display=figures.append):
        analysis["curves"](analysis["plot_rows"](points), None, True)
    assert len(figures) == 2
    for fig in figures:
        ax = fig.axes[0]
        assert len(ax.patches) == 2 and ax.get_xticklabels()[0].get_text().startswith("TetraBFT")
        assert ax.get_title() == ""  # Deployment details are now in the caption.


def check_size_sweep(state, analysis):
    import pandas as pd

    study = state["STUDY"]
    loads = {"shabdiz": (1, 2, 200), "forget_it": (2, 2, 75),
             "shabdiz_off": (1, 2, 200), "tetrabft": (2, 2, 100)}
    options = dict(sizes=[4, 49, 7, 31, 16], protocols=list(loads), repeats=2, protocol_loads=loads)
    if study == "size_four_regions":
        check_layouts(state, analysis)
        selected = ["us-west2-a", "us-east1-c", "us-central1-f", "us-west1-b"]
        options.update(placements=["alternating"], regions=selected, client_zones=selected[:2])
    trials = state["plan"]({**state["OPTIONS"], **options})
    assert trials == plan(study, "gcp", **options)
    assert [t["replicas"] for t in trials] == [n for n in (49, 31, 16, 7, 4) for _ in range(8)]
    assert [t["mode"] for t in trials[:8]] == list(loads) + list(loads)[1:] + ["shabdiz"]
    with redirect_stdout(StringIO()):
        preview = state["preview"](trials)
    assert list(preview.delete_before[preview.delete_before > 0]) == [18, 15, 9, 3]
    assert list(preview.in_flight[:4]) == [400, 300, 400, 400]
    independent = dict(options, protocol_loads={**loads, "shabdiz_off": (1, 1, 100)})
    separate = state["plan"]({**state["OPTIONS"], **independent})
    assert separate == plan(study, "gcp", **independent)
    assert [t["in_flight"] for t in separate[:4]] == [400, 300, 100, 400]
    if study == "size_four_regions":
        assert trials[0]["replica_zones"] == (selected * 13)[:49]
        sweep = dict(protocols=["shabdiz", "forget_it", "tetrabft"], protocol_loads={},
                     sizes=[49, 31, 16, 7, 4], repeats=1, placements=["alternating"],
                     loads=[(2, 2, 75), (2, 2, 100), (2, 2, 150), (2, 2, 200)])
        matched = state["plan"]({**state["OPTIONS"], **sweep})
        assert matched == plan(study, "gcp", **sweep) and len(matched) == 60
        assert all(t["input_window_batches"] == 14 for t in matched)
        assert len(set(map(case_path, matched))) == 60

    for cls in (state["Fleet"], Fleet):
        with tempfile.TemporaryDirectory() as tmp, patch("shutil.which", return_value="gcloud"), \
                redirect_stdout(StringIO()):
            fleet = cls(Path(tmp), project="mock")
            fleet.image = "mock"
            fleet.revision = "a" * 40
            fleet.provision = lambda vm: vm.update(state="built")
            fleet.remove = lambda vm: vm.update(state="deleted")
            for t in trials:
                active = fleet.placement(t)
                replicas = {str(i) for i in range(1, t["replicas"] + 1)}
                clients = {"client", "load-1"} if t["active_clients"] == 2 else {"client"}
                assert set(active) == replicas | clients
                assert set(fleet.fleet) == replicas | {"client", "load-1"}
                assert len(fleet.history) == 51
                for vm in fleet.history:
                    assert vm["state"] == ("built" if vm["role"] in fleet.fleet else "deleted")
            fleet.__exit__(None, None, None)
            assert not fleet.fleet and all(vm["state"] == "deleted" for vm in fleet.history)

    # Same aggregate but different client layouts are distinct comparisons.
    rows = []
    for t in trials:
        row = dict(t, **analysis["size_fields"](t), analysis_start=t["start"], analysis_end=t["end"],
                   delay_ms=0, throughput_ops_sec=100, mean_latency_ms=2)
        row["series"] = analysis["label"](row, False)
        rows.append(row)
    data = pd.DataFrame(rows)
    summary = analysis["summarize"](data)
    assert len(summary) == 20 and all(summary.repeats == 2)
    assert "400 outstanding (1×2×200)" in summary.series.iloc[0]
    pairs = analysis["paired"](data)
    assert len(pairs) == 10 and set(pairs.mode_baseline) == {"shabdiz_off"}
    data.loc[data["mode"] == "shabdiz_off", "client_placement"] = "other"
    assert analysis["paired"](data).empty


def check_results(state, analysis):
    """Exercise the actual folder setup twice without launching any roles."""
    platform, study = state["PLATFORM"], state["STUDY"]
    assert analysis["root"] == Path.cwd() / "results" / platform / study

    def archive(path):
        path.write_bytes(b"fresh source")
        path.with_name("main.bundle").write_bytes(b"fresh bundle")
        return "test", "hash"

    with tempfile.TemporaryDirectory() as tmp, redirect_stdout(StringIO()):
        base = Path(tmp).resolve()
        expected = base / platform / study
        other = "gcp" if platform == "local" else "local"
        keep = [base / other / study / "keep", base / platform / "another_study" / "keep"]
        for path in keep:
            path.parent.mkdir(parents=True)
            path.touch()
        source = base / "checkout"
        (source / "src").mkdir(parents=True)
        (source / "Makefile").touch()
        (source / "src/main.cpp").touch()
        def begin(trials):
            if platform == "local":
                root, _ = state["new_session"](source, trials)
            else:
                root = state["new_session"](trials)
                assert (root / "_run/source.tar.gz").read_bytes() == b"fresh source"
                assert (root / "_run/main.bundle").read_bytes() == b"fresh bundle"
            assert root == expected
            assert len(json.loads((root / "_run/manifest.json").read_text())["trials"]) == len(trials)
            return root

        with patch.dict(state, RESULTS=base, archive_main=archive):
            trials = state["plan"](dict(state["OPTIONS"], repeats=2))
            assert {t["workload_seed"] for t in trials} == {1, 2}
            assert all(t["workload_seed"] == t["repeat"] for t in trials)
            preview = state["preview"](trials)
            assert set(preview.action) == {"new"}
            assert all(t["client_delivery"] == "broadcast_f_plus_one" for t in trials)
            assert (preview.max_async_per_client * preview.active_clients == preview.in_flight).all()
            assert (preview.confirmations_required == (preview.replicas - 1) // 3 + 1).all()
            root = begin(trials)
            for t in trials:
                assert state["case_path"](t) == analysis["case_path"](t) == case_path(t)
                folder = state["start_trial"](root, t)
                assert folder == root / case_path(t) / f"repeat-{t['repeat']:02d}"
                (folder / "verified.json").write_text("{}")
            assert set(state["preview"](trials).action) == {"replace"}
            saved = analysis["result_groups"](root, platform, study)
            assert saved == result_groups(root, platform, study)
            # Multi-client delay sweeps have a different launch lead from single-client sweeps.
            assert len(saved) == (2 if study == "delay" and platform == "local" else 1)
            assert sum(len(g["trials"]) for g in saved) == len(trials)
            if platform == "gcp":
                check_resume(state, root, trials)
            # A resumed plan can start at a previously later protocol/load.
            last = dict(trials[-1], trial=1, repeat=1, workload_seed=1)
            case = root / case_path(last)
            marker = case / "old.txt"
            marker.touch()
            untouched = [f for g in saved for f in g["folders"] if f.parent != case]
            # Changing the input window must replace only the selected case.
            changed = dict(last, input_window_batches=2)
            assert root / case_path(changed) == case
            assert list(state["preview"]([changed]).action) == ["replace"]
            begin([changed])
            assert marker.exists()  # Nothing selected is cleared until it actually starts.
            new = state["start_trial"](root, changed)
            assert not marker.exists() and not (case / "repeat-02").exists()
            assert not (new / "verified.json").exists()
            (new / "failed.json").touch()
            assert list(state["preview"]([last]).action) == ["retry"]
            groups = analysis["result_groups"](root, platform, study)
            assert [f for g in groups for f in g["folders"]] == untouched
            begin([last])
            new = state["start_trial"](root, last)
            assert not (new / "failed.json").exists()
            (new / "verified.json").write_text("{}")
            groups = analysis["result_groups"](root, platform, study)
            assert {f for g in groups for f in g["folders"]} == {*untouched, new}
            assert all((f / "verified.json").read_text() == "{}" for f in untouched)
            if untouched:
                # Changing the checkout on a later invocation must never relabel older data.
                path = case / "manifest.json"
                meta = json.loads(path.read_text())
                path.write_text(json.dumps(dict(meta, revision="another-build")))
                assert len(analysis["result_groups"](root, platform, study)) == len(saved) + 1
        assert all(p.exists() for p in keep)


def check_resume(state, root, trials):
    """Keep verified cases intact, including when a replacement fails to provision."""
    assert not state["RESUME"]
    checked = []

    def verify(folder, old):
        assert json.loads((folder / "plan.json").read_text()) == old
        checked.append(folder)

    resume = state["remaining_trials"]
    assert not resume(root, trials, verify) and len(checked) == len(trials)
    last = root / case_path(trials[-1])
    failed = last / "repeat-02/failed.json"
    failed.touch()
    retry = resume(root, trials, verify)
    assert retry == remaining_trials(root, trials, verify)
    assert [t["trial"] for t in retry] == [1, 2]
    assert [t["repeat"] for t in retry] == [1, 2]
    assert all(root / case_path(t) == last for t in retry)
    if "client_pool_zones" in retry[0]:
        assert retry[0]["client_pool_zones"] == retry[0]["client_zones"]
    failed.unlink()
    for change in (dict(duration=trials[0]["duration"] + 1), dict(input_window_batches=2),
                   dict(workload_seed=42)):
        try:
            resume(root, [dict(trials[0], **change)], verify)
        except ValueError as exc:
            assert "Saved settings differ" in str(exc)
        else:
            raise AssertionError("Resumed a different measurement plan")

    class BuildFailure:
        def __init__(self, *args, **kwargs):
            pass

        def __enter__(self):
            return self

        def placement(self, trial):
            raise RuntimeError("Injected build failure")

        def __exit__(self, *exc):
            pass

    marker = root / case_path(trials[0]) / "repeat-01/verified.json"
    before = marker.stat().st_mtime_ns
    with patch.dict(state, Fleet=BuildFailure):
        try:
            state["run_study"](trials)
        except RuntimeError as exc:
            assert str(exc) == "Injected build failure"
        else:
            raise AssertionError("Build failure hidden")
    assert marker.stat().st_mtime_ns == before


def check_client_vms(state, analysis):
    import pandas as pd
    options = dict(state["OPTIONS"], client_vms=[2, 4, 8], outstanding=[400, 800], repeats=2)
    trials = state["plan"](options)
    assert trials == plan("client_vms", "gcp", **options)
    assert len({state["case_path"](t) for t in trials}) == 24
    assert all(t["in_flight"] % t["client_threads"] == 0 for t in trials)
    for wrong in (dict(client_vms=[2, 2]), dict(client_vms=4), dict(outstanding=[300])):
        try:
            state["plan"]({**options, **wrong})
        except ValueError:
            continue
        raise AssertionError("Invalid client layout accepted")
    rows = []
    for t in trials:
        row = dict(t, delay_ms=0, throughput_ops_sec=1000 * t["active_clients"],
                   mean_latency_ms=1, series=analysis["label"](t, False))
        rows.append(row)
    summary = analysis["summarize"](pd.DataFrame(rows))
    assert len(summary) == 24 and summary.repeats.eq(2).all()
    assert summary.throughput_change_pct.dropna().tolist() == [100.0] * 16
    assert summary.loc[summary.active_clients == 2, "previous_client_vms"].isna().all()
    capacity = []
    with patch.dict(analysis, display=capacity.append), redirect_stdout(StringIO()):
        analysis["show_client_capacity"](summary)
    assert len(capacity[0]) == 4 and not capacity[0].below_5_pct.any()
    shown = []
    with patch.dict(analysis, FORMATS=(), display=shown.append, PROTOCOLS=["shabdiz"]):
        analysis["curves"](analysis["plot_rows"](summary), None, True)
    assert len(shown) == 2
    for fig in shown:
        ax = fig.axes[0]
        assert ax.get_xlabel() == "Client VMs"
        assert [list(item.lines[0].get_xdata()) for item in ax.containers] == [[2, 4, 8]] * 2


def load_output(analysis, summary):
    shown, text = [], StringIO()
    with patch.dict(analysis, display=shown.append), redirect_stdout(text):
        analysis["show_load_candidates"](summary)
    choices = [ast.literal_eval(block) for block in re.findall(r"protocol_loads=(\{.*?\}),", text.getvalue(), re.S)]
    return shown, choices, text.getvalue()


def check_window_selection(state, analysis):
    import pandas as pd
    rows = []
    for vms in (2, 4):
        trials = state["plan"](dict(state["OPTIONS"], client_vms=vms, protocols=["shabdiz"],
                                    outstanding=[200, 400, 600], repeats=3))
        for t in trials:
            rates = {200: [910, 920, 2000], 400: [950, 960, 970], 600: [980, 1000, 1020]}
            rate = rates[t["in_flight"]][t["repeat"] - 1]
            rows.append(dict(t, throughput_ops_sec=rate, mean_latency_ms=2, delay_ms=0,
                             series=analysis["label"](t, False)))
    summary = analysis["summarize"](pd.DataFrame(rows))
    assert summary.series.nunique() == 2 and summary.repeats.eq(3).all()
    assert summary.loc[summary.load_candidate, "in_flight"].tolist() == [400, 400]
    assert summary.loc[summary.load_candidate, "slots_per_thread"].tolist() == [100, 50]
    assert summary.loc[summary.in_flight == 200, "pct_of_peak"].tolist() == [92, 92]
    shown, choices, _ = load_output(analysis, analysis["compact_summary"](summary))
    assert choices == [{"shabdiz": (2, 2, 100)}, {"shabdiz": (4, 2, 50)}]
    assert all(table.peak_ops_sec.tolist() == [1000] for table in shown)
    # Test the threshold before display rounding, including the exact boundary.
    boundary = pd.DataFrame(rows)
    boundary["throughput_ops_sec"] = boundary.in_flight.map({200: 949.64, 400: 950, 600: 1000})
    assert load_output(analysis, analysis["summarize"](boundary))[1] == choices
    # A separate revision with only one load must never contribute a choice.
    separate = summary.iloc[:1].assign(comparison_group=2, load_candidate=False)
    mixed = pd.concat([summary.assign(comparison_group=1), separate], ignore_index=True)
    assert load_output(analysis, mixed)[1] == choices


def check_four_region_calibration(state, analysis):
    import pandas as pd
    from scripts.analysis import summarize
    from scripts.experiments import preview

    trials = state["trials"]
    with redirect_stdout(StringIO()):
        pd.testing.assert_frame_equal(state["result"], preview(trials))
    assert list(state["result"].slots_per_thread) == [50]*3 + [75]*3 + [100]*3
    assert len({tuple(t["replica_zones"]) for t in trials}) == 1
    options = dict(regions=["us-west2-a", "us-east1-c", "us-central1-f", "us-west1-b"],
                   placements=["alternating", "randomized"], placement_seed=17, repeats=2)
    options["client_zones"] = options["regions"]
    trials = state["plan"](dict(state["OPTIONS"], **options))
    assert trials == plan("outstanding_four_regions", "gcp", **options)
    assert len(set(map(case_path, trials))) == 18
    rows = []
    for t in trials:
        assert state["case_path"](t) == analysis["case_path"](t) == case_path(t)
        # The two placements have different peak rates and different best loads.
        rates = ([96, 100, 90] if t["placement_strategy"] == "alternating" else [120, 190, 200])
        row = dict(t, **analysis["size_fields"](t), analysis_start=t["start"], analysis_end=t["end"],
                   delay_ms=0, throughput_ops_sec=rates[t["in_flight"] // 200 - 2], mean_latency_ms=20)
        row["series"] = analysis["label"](row, False)
        rows.append(row)
    data = pd.DataFrame(rows)
    stats = analysis["summarize"](data)
    pd.testing.assert_frame_equal(stats, summarize(data))
    assert len(stats) == 18 and stats.repeats.eq(2).all()
    selected = stats[stats.load_candidate]
    assert selected.groupby("placement_id").in_flight.apply(list).to_dict() == {
        "alternating": [400]*3, "randomized_seed17": [600]*3}
    assert len(analysis["paired"](data)) == 24
    compact = analysis["compact_summary"](stats)
    _, choices, _ = load_output(analysis, compact)
    assert choices == [{mode: (4, 2, slots) for mode in state["OPTIONS"]["protocols"]}
                       for slots in (50, 75)]
    single = compact[compact.placement_id == "randomized_seed17"]
    # Removing a non-candidate point leaves an uneven sweep with a warning.
    _, uneven, text = load_output(analysis, single.iloc[1:])
    assert uneven == choices[1:] and "repeat counts differ" in text
    assert not load_output(analysis, single.assign(load_candidate=False))[1]
    figures = []
    with patch.dict(analysis, LABEL_LOADS=True, FORMATS=(), PROTOCOLS=["tetrabft", "shabdiz"], display=figures.append):
        analysis["curves"](analysis["plot_rows"](stats[stats.placement_id == "alternating"]), None, True)
    assert len(figures) == 3
    for fig in figures:
        ax = fig.axes[0]
        assert ax.get_title() == ""  # Deployment details are now in the caption.
        assert len(ax.get_legend_handles_labels()[1]) == 2
    for fig in figures[:2]:
        assert [list(c.lines[0].get_xdata()) for c in fig.axes[0].containers] == [[400, 600, 800]] * 2
    assert {t.get_text() for t in figures[2].axes[0].texts} == {"400", "600", "800"}


def check_load_overview(analysis):
    """Two launches with different builds and VM images on either side of load 300."""
    import pandas as pd
    from scripts.analysis import analyze
    from scripts.records import save
    from scripts.results import prepare_run, start_trial

    modes = ["shabdiz", "forget_it", "iths", "tetrabft", "simple_it", "pbft_fixed", "pbft_rotating"]
    expected = [100, 150, 200, 300, 400, 500]
    with tempfile.TemporaryDirectory() as tmp, redirect_stdout(StringIO()):
        root = Path(tmp) / "gcp/outstanding"
        for build, selection in [("a", expected[:4]), ("b", expected[4:])]:
            trials = plan("outstanding", "gcp", sizes=[16], protocols=modes, client_vms=1, outstanding=selection,
                          start=0, end=2, duration=2)
            work = prepare_run(root, trials)
            save(work / "manifest.json", dict(platform="gcp", study="outstanding", benchmark_version=12,
                 trials=trials, revision=build*40, source_sha256=build*64, modified=False,
                 environment={"image": "image-" + build, "machine": "e2-standard-4"},
                 created_utc="2026-01-01T00:00:00Z"))
            for t in trials:
                folder = start_trial(root, t)
                # Synthetic ACK records exercise the same verifier as real trials.
                n = t["active_clients"]
                mode = t["mode"]
                rate = t["in_flight"] * (1 + modes.index(mode))
                recovery = {"shabdiz": "wish", "iths": "synchronized_blog_views",
                            "tetrabft": "suffix_view_change", "forget_it": "guarded_view_change"}
                pbft = mode.startswith("pbft")
                fields = {k: t[k] for k in ("protocol", "replicas", "in_flight", "active_clients",
                          "client_threads", "replica_delay_us", "batch_size", "read_percent")}
                save(folder / "client.json", dict(**fields, benchmark_version=12, batching="leader_fifo",
                     client_delivery="broadcast_f_plus_one", verified_replicas=16,
                     confirmations_required=6, max_async_per_client=t["in_flight"] // n,
                     workload_seed=t["repeat"], zipfian_n=1000000, zipfian_alpha=0.99,
                     verified_ids=",".join(map(str, range(1, 17))), skip_failed_leaders=t["hints"],
                     pipeline=t["pipeline"] if mode=="shabdiz" else None,
                     catch_up=t["catch_up"] if mode=="shabdiz" else None,
                     iths_rotate=t["iths_rotate"] if mode=="iths" else None,
                     delta_ms=None if mode=="shabdiz" or pbft else t["delta_ms"],
                     pbft_timeout_ms=t["pbft_timeout_ms"] if pbft else None,
                     recovery=recovery.get(mode, "signed_view_change" if pbft else "reliable_notification"),
                     warmup_seconds=0, seconds=2, cooldown_seconds=0, acked_ops=2*rate,
                     executed_ops=2*rate, executed_batches=2*rate//100, client_frames_per_replica=2*rate,
                     reads_acked_total=0, partial_ops=0, client_start_ms=1, start_skew_ms=0,
                     input_window_batches=t["input_window_batches"], proposals=2*rate//100,
                     real_proposals=2*rate//100, empty_proposals=0, empty_proposal_pct=0,
                     pipeline_utilization_pct=100, throughput_ops_sec=rate, mean_latency_ms=1))
                (folder / "client.log").write_text("".join(
                    f"[CLIENT_START] index={i} unix_ms=1\n" +
                    "".join(f"[CLIENT_SEC] index={i} sec={s} requests={rate//n} latency_sum_us={1000*rate//n}\n"
                            for s in (1, 2)) for i in range(n)))
                (folder / "verified.json").write_text("{}")

        out = root / "analysis"
        shown = []
        with patch.dict(analysis, FORMATS=(), display=shown.append):
            summary = analysis["analyze"](root)
        assert len(shown) == 3
        for figure in shown:
            ax = figure.axes[0]
            assert len(ax.lines) == 7, [list(line.get_xdata()) for line in ax.lines]
            assert all(len(line.get_xdata()) == 6 for line in ax.lines)
            assert len({line.get_color() for line in ax.lines}) == 7
            labels = [text.get_text() for text in ax.get_legend().get_texts()]
            assert sorted(labels) == sorted(analysis["LEGEND"][mode] for mode in modes)
        for figure in shown[:2]:
            ax = figure.axes[0]
            assert list(ax.get_xticks()) == expected
            assert all(list(line.get_xdata()) == expected for line in ax.lines)
        assert len(summary) == 42
        assert len(pd.read_csv(out / "group-01/paired.csv")) == 24
        assert len(pd.read_csv(out / "group-02/paired.csv")) == 12
        assert not (out / "paired.csv").exists()
        saved = pd.read_csv(out / "summary.csv")
        for mode in modes:
            rows = saved[saved["mode"] == mode].sort_values("in_flight")
            assert list(rows.in_flight) == expected
            assert list(rows.revision) == ["a"*40]*4 + ["b"*40]*2
        # Only the figures change when we show two protocols across both builds.
        csvs = {p: p.read_bytes() for p in out.rglob("*.csv")}
        shown.clear()
        selected = ["shabdiz", "forget_it"]
        with patch.dict(analysis, PROTOCOLS=selected, FORMATS=(), display=shown.append):
            filtered = analysis["analyze"](root)
        assert len(shown) == 3
        for figure in shown:
            ax = figure.axes[0]
            assert len(ax.lines) == 2 and all(len(line.get_xdata()) == 6 for line in ax.lines)
            assert [t.get_text() for t in ax.get_legend().get_texts()] == ["Shabdiz", "Forget-IT"]
        pd.testing.assert_frame_equal(filtered, summary)
        assert {p: p.read_bytes() for p in out.rglob("*.csv")} == csvs
        assert json.loads((out / "settings.json").read_text())["plot_protocols"] == selected
        shown.clear()
        with patch.dict(analysis, PROTOCOLS=["shabdiz_off"], FORMATS=(), display=shown.append):
            pd.testing.assert_frame_equal(analysis["analyze"](root, timeline=True), summary)
        assert not shown
        # An additional layout at one load must not split every other load.
        extra = saved[saved.in_flight == 150].assign(active_clients=2, threads_per_client=1)
        duplicate = pd.concat([saved, extra], ignore_index=True)
        segments = analysis["curve_segments"](duplicate, "in_flight")
        assert sum(len(points) for points, _ in segments) == 49
        lines = [points for points, style in segments if style.get("linestyle") != "none"]
        assert len(lines) == 7
        assert all(list(g.in_flight) == [100, 200, 300, 400, 500] for g in lines)
        cli = analyze("outstanding", "gcp", session=root, window=(0, 1), show=False)
        assert set(cli.in_flight) == set(expected)
        assert len(pd.read_csv(out / "window-0-1/summary.csv")) == 42
        assert (out / "window-0-1/throughput_ops_sec.png").is_file()

        # A single build still gives one continuous series per protocol.
        # A failed rerun must never reappear just because the old log exists.
        for manifest in root.glob("*/*/manifest.json"):
            data = json.loads(manifest.read_text())
            save(manifest, dict(data, revision="a"*40, source_sha256="a"*64, environment={}))
        (folder / "failed.json").touch()
        shown.clear()
        with patch.dict(analysis, FORMATS=(), display=shown.append):
            summary = analysis["analyze"](root)
        assert len(summary) == 41 and "comparison_group" not in summary
        assert len(shown[0].axes[0].lines) == 7
        assert len(pd.read_csv(out / "paired.csv")) == 35
        # Join the plotted loads while keeping window-specific statistics separate.
        legacy = root/"shabdiz/n16_load100_1x2x50_us-central1-c"
        # A leftover suffixed copy should neither be loaded nor break verification.
        shutil.copytree(legacy, legacy.with_name(legacy.name + "_iw8"))
        manifest = json.loads((legacy/"manifest.json").read_text())
        old = manifest["trials"][0]
        old["input_window_batches"] = 2
        save(legacy/"manifest.json", manifest)
        save(legacy/"repeat-01/plan.json", old)
        client = legacy/"repeat-01/client.json"
        raw = json.loads(client.read_text())
        raw["input_window_batches"] = 2
        save(client, raw)
        shown.clear()
        with patch.dict(analysis, FORMATS=(), display=shown.append, PROTOCOLS=["shabdiz"], PLOT_UTILIZATION=True):
            with redirect_stdout(StringIO()) as output:
                mixed = analysis["analyze"](root)
        assert "Shabdiz used 2 batches at 100" in output.getvalue()
        assert set(mixed.input_window_batches) == {2, 14}
        assert mixed[mixed.input_window_batches == 2].real_proposals.notna().all()
        assert mixed[mixed.input_window_batches == 14].pipeline_utilization_pct.eq(100).all()
        assert not mixed.loc[mixed.input_window_batches == 2, "load_candidate"].any()
        assert len(shown) == 4
        for fig in shown:
            ax = fig.axes[0]
            assert len(ax.lines) == 1 and len(ax.lines[0].get_xdata()) == 6
            assert len(ax.get_legend().get_texts()) == 1
        assert list(shown[0].axes[0].lines[0].get_xdata()) == expected
        assert list(shown[2].axes[0].lines[0].get_ydata()) == [100] * 6
        assert len(pd.read_csv(out/"group-01/paired.csv")) == 29

        for wrong in [dict(workload_seed=2), dict(zipfian_n=3), dict(zipfian_alpha=1),
                      dict(client_delivery="sequential"), dict(confirmations_required=1),
                      dict(max_async_per_client=0), dict(batching="fixed"), dict(partial_ops=100), dict(benchmark_version=9)]:
            save(client, {**raw, **wrong})
            try:
                analysis["verify"](client.parent, old)
            except ValueError:
                continue
            raise AssertionError(f"Accepted inconsistent workload {wrong}")
        # A sequential run must remain readable without joining the parallel curve.
        manifest["benchmark_version"] = raw["benchmark_version"] = 11
        del old["client_delivery"], raw["client_delivery"]
        del raw["confirmations_required"], raw["max_async_per_client"]
        save(legacy/"manifest.json", manifest)
        save(legacy/"repeat-01/plan.json", old)
        save(client, raw)
        analysis["verify"](client.parent, old)
        for group_results in (result_groups, analysis["result_groups"]):
            groups = group_results(root, "gcp", "outstanding")
            assert sum(len(g["trials"]) for g in groups) == 40
            assert all(g["benchmark_version"] == 12 for g in groups)
        # A fixed-group result is readable separately but cannot enter
        # the leader-selected calibration, even on the same workload seed.
        manifest["benchmark_version"] = raw["benchmark_version"] = 10
        del old["batching"], raw["batching"]
        save(legacy/"manifest.json", manifest)
        save(legacy/"repeat-01/plan.json", old)
        save(client, raw)
        analysis["verify"](client.parent, old)
        for group_results in (result_groups, analysis["result_groups"]):
            groups = group_results(root, "gcp", "outstanding")
            assert sum(len(g["trials"]) for g in groups) == 40
            assert all(g["benchmark_version"] == 12 for g in groups)
        # Version 9 can be inspected on its own. A new study must never
        # connect a three-key result to a corrected Zipf curve.
        manifest["benchmark_version"] = raw["benchmark_version"] = 9
        del old["workload_seed"]
        for key in ("workload_seed", "zipfian_n", "zipfian_alpha", "input_window_batches",
                    "real_proposals", "empty_proposals", "empty_proposal_pct", "pipeline_utilization_pct"):
            del raw[key]
        del old["input_window_batches"]
        save(legacy/"manifest.json", manifest)
        save(legacy/"repeat-01/plan.json", old)
        save(client, raw)
        groups = analysis["result_groups"](root, "gcp", "outstanding")
        assert sum(len(g["trials"]) for g in groups) == 40
        assert all(g["benchmark_version"] == 12 for g in groups)
        archive = Path(tmp)/"old"
        shutil.copytree(legacy, archive/"shabdiz"/legacy.name)
        with patch.dict(analysis, FORMATS=(), display=shown.append):
            previous = analysis["analyze"](archive)
        assert list(previous.input_window_batches) == [2]


def expected_plan(study, platform, **overrides):
    if study != "delay" or platform == "gcp":
        return plan(study, platform, **overrides)
    # Section 6 joins two CLI plans without crossing each size with the other size's load.
    modes = ["shabdiz", "tetrabft", "forget_it"]
    trials = plan("delay", "local", protocols=modes, **overrides)
    trials += plan("delay", "local", protocols=modes, sizes=[16], loads=[(2, 2, 125)],
                   delays=[0, 5, 10, 15], **overrides)
    return [dict(t, trial=i) for i, t in enumerate(trials, 1)]


def check_delay(state, analysis):
    import pandas as pd

    assert not state["TIMELINE"] and not analysis["TIMELINE"]
    assert analysis["PROTOCOLS"] == state["OPTIONS"]["protocols"] == ["shabdiz", "tetrabft", "forget_it"]
    assert len(state["trials"]) == 90
    case = dict(replicas=7, load=(2, 2, 100), delays=[0, 0.5])
    options = dict(state["OPTIONS"], sweeps=[case], protocols=["forget_it", "tetrabft"])
    assert state["plan"](options) == plan("delay", "local", protocols=options["protocols"],
                                          sizes=[7], loads=[case["load"]], delays=case["delays"])
    for sweeps in ([], [case, case], [dict(case, replicas=8)], [dict(case, delays=[0.5, 0.5001])],
                   [dict(case, delays=[-1])], [dict(case, load=(1, 1, 10))]):
        try:
            state["plan"](dict(options, sweeps=sweeps))
        except ValueError:
            pass
        else:
            raise AssertionError(f"Invalid delay sweep accepted {sweeps}")

    rows = [dict(t, delay_ms=t["replica_delay_us"] / 1000, observed_delay_ms=t["replica_delay_us"] / 1000,
                 throughput_ops_sec=100 * t["repeat"], mean_latency_ms=5, proposals=10, real_proposals=8,
                 empty_proposals=2, empty_proposal_pct=20, pipeline_utilization_pct=80, early_proposal_pct=None)
            for t in state["trials"]]
    stats = analysis["summarize"](pd.DataFrame(rows)).assign(comparison_group=1, revision="test")
    assert len(stats) == 30 and stats.repeats.eq(3).all()
    assert stats.throughput_ops_sec.eq(200).all()
    assert stats.throughput_ops_sec_min.eq(100).all() and stats.throughput_ops_sec_max.eq(300).all()
    shown = []
    with patch.dict(analysis, PROTOCOLS=["tetrabft", "shabdiz"], FORMATS=(), display=shown.append):
        analysis["curves"](analysis["plot_rows"](stats), None, True)
    assert len(shown) == 1 and len(shown[0].axes) == 4
    for i, ax in enumerate(shown[0].axes):
        assert ax.get_legend_handles_labels()[1] == ["TetraBFT", "Shabdiz"]
        assert list(ax.get_xticks()) == ([0, .5, 1, 5, 10, 25] if i % 2 == 0 else [0, 5, 10, 15])


def check_pipeline_math(trials, analysis):
    import pandas as pd

    # Use unequal baselines so an accidental ratio of averages gives a different gain.
    rows = []
    for t in trials:
        rate = 100 * t["repeat"] + (30 if t["pipeline"] else 0)
        rows.append(dict(t, delay_ms=t["replica_delay_us"] / 1000,
                         analysis_start=t["start"], analysis_end=t["end"],
                         throughput_ops_sec=rate, mean_latency_ms=3 if t["pipeline"] else 4,
                         early_proposal_pct=75 if t["pipeline"] else 0))
    pairs = analysis["paired"](pd.DataFrame(rows))
    summary = analysis["pipeline_summary"](pairs)
    assert len(pairs) == 9 and list(summary.delay_ms) == [0, 5, 10]
    assert (summary.repeats == 3).all()
    assert (summary.throughput_gain_pct - (30 + 15 + 10) / 3).abs().max() < 1e-9
    assert (summary.latency_reduction_pct == 25).all()
    points = analysis["summarize"](pd.DataFrame([dict(row, series=analysis["NAMES"][row["mode"]])
                                                  for row in rows]))
    shown = []
    with patch.dict(analysis, PROTOCOLS=["shabdiz_off"], FORMATS=(), display=shown.append):
        analysis["curves"](analysis["plot_rows"](points), summary, None, True)
    assert len(shown) == 2  # No gain figure when hiding one side of a comparison.
    assert all(fig.axes[0].get_legend_handles_labels()[1] == ["Pipeline off"] for fig in shown)
    try:
        analysis["paired"](pd.DataFrame(rows[1:]))
    except ValueError as exc:
        assert "Missing matching pipeline trial" in str(exc)
    else:
        raise AssertionError("Incomplete pair accepted")


def check_collection_detail(analysis, trials):
    import pandas as pd
    study = analysis["STUDY"]
    expected = {
        "collection_rounds": ["5 rounds", "50 rounds", "100 rounds", "300 rounds"],
        "collection_latency": ["northamerica-northeast2", "asia-northeast1", "europe-west3", "asia-south1"],
        "collection_size": ["n=4", "n=8", "n=16", "n=24"],
    }[study]
    # Match a saved sweep with no control and a sub-second event midway through a bin.
    rows = pd.DataFrame([dict(t, first_collect_s=90.25, collection_complete_s=90.25 + t["collection_rounds"] / 50,
                              observed_rounds=t["collection_rounds"])
                         for t in reversed(trials) if t["collection_rounds"]])
    seconds = pd.DataFrame([dict(trial=t, second=s, acked_ops=s, mean_latency_ms=1000/s, latency_sum_us=1_000_000)
                            for t in rows.trial for s in range(1, 181)])
    shown = []
    with patch.dict(analysis, FORMATS=(), display=shown.append, CONTEXT_SECONDS=5, SHOW_FULL_RUN=False):
        analysis["timelines"](analysis["plot_rows"](rows), seconds, None, True, None)
    detail, = shown
    if study == "collection_latency":
        assert analysis["REGIONS"] == expected
        assert analysis["region_id"]("us-central1-a") == "us-central1"
        assert analysis["region_id"]("us-central1") == "us-central1"
        detail.canvas.draw()
        assert all(ax.texts[0].get_window_extent().x0 >= 0 for ax in detail.axes[::2])
        full = []
        selected = ["us-west1", "europe-west3", "asia-northeast1"]
        with patch.dict(analysis, REGIONS=selected, FORMATS=(), display=full.append, SHOW_FULL_RUN=True):
            visible = analysis["plot_rows"](rows)
            analysis["timelines"](visible, seconds, None, True, None)
            analysis["timelines"](visible, seconds, None, True, (0, 10))
        assert len(full) == 5
        assert [a.texts[0].get_text() for a in full[0].axes[::2]] == selected
        for fig in full[1:]:
            assert fig.axes[0].get_legend_handles_labels()[1] == selected
        with patch.dict(analysis, REGIONS=[]):
            assert analysis["plot_rows"](rows).empty
        assert len(analysis["plot_rows"](rows)) == len(expected)
    assert len(detail.axes) == 2 * len(expected)
    assert [a.texts[0].get_text() for a in detail.axes[::2]] == expected
    rate = detail.axes[0]
    assert rate.texts[1].get_text() == {"collection_rounds": "100 ms", "collection_latency": "5 rounds\n100 ms",
                                        "collection_size": "50 rounds\n1.000 s"}[study]
    expected_limits = (-5, 11) if study == "collection_rounds" else (-5, 6)
    assert all(a.get_xlim() == expected_limits for a in detail.axes)
    step = rate.patches[-1].get_data()
    i = list(step.values).index(91)
    assert list(step.edges[i:i+2]) == [-.25, .75]
    assert rate.get_ylim() == detail.axes[-2].get_ylim()
    assert detail.axes[1].get_ylim() == detail.axes[-1].get_ylim()


def check_plot_protocols(analysis, trials):
    import pandas as pd

    if analysis["STUDY"] == "delay":
        assert set(analysis["PROTOCOLS"]) <= set(analysis["NAMES"])
    else:
        assert set(analysis["PROTOCOLS"]) == set(analysis["NAMES"])
    counts = dict(input_window_batches=14, proposals=4, empty_proposals=3, real_proposals=1,
                  empty_proposal_pct=75, pipeline_utilization_pct=25)
    analysis["verify_proposals"](counts, trials[0])
    for mismatch in (dict(empty_proposals=1), dict(input_window_batches=2), dict(pipeline_utilization_pct=50)):
        try:
            analysis["verify_proposals"]({**counts, **mismatch}, trials[0])
        except ValueError:
            continue
        raise AssertionError("Invalid proposal diagnostic accepted")
    data = pd.DataFrame(trials)
    with patch.dict(analysis, PROTOCOLS=[]):
        assert analysis["plot_rows"](data).empty
    if analysis["STUDY"] == "communication":
        rows = data.iloc[:2].copy()
        rows["comparison_group"] = [1, 2]
        for i, kind in enumerate(analysis["CATEGORIES"], 1):
            rows[kind + "_bytes_per_committed_txn"] = [i, 2 * i]
        rows["bytes_per_committed_txn"] = [10, 20]
        rows["messages_per_committed_txn"] = [1.25, 2.5]
        shown = []
        with patch.dict(analysis, FORMATS=(), display=shown.append):
            analysis["communication_plots"](rows, None, True)
        fig, = shown
        byte_ax, message_ax = fig.axes
        assert byte_ax.get_shared_y_axes().joined(byte_ax, message_ax)
        assert len(byte_ax.get_yticklabels()) == 2 and byte_ax.yaxis_inverted()
        assert len(byte_ax.containers) == 4
        assert [sum(bars[i].get_width() for bars in byte_ax.containers) for i in range(2)] == [10, 20]
        assert [bar.get_width() for bar in message_ax.patches] == [1.25, 2.5]
        return
    if analysis["PLATFORM"] != "local" or analysis["STUDY"] not in ("throughput", "failure"):
        return
    data = data.assign(analysis_start=data.start, analysis_end=data.end)
    if analysis["STUDY"] == "failure":
        data["crash_times_s"] = [[12.25]] * len(data)
    times = pd.DataFrame([dict(trial=t["trial"], second=s, acked_ops=100)
                          for t in trials for s in (1, 2)])
    shown = []
    with patch.dict(analysis, PROTOCOLS=["forget_it", "shabdiz"], FORMATS=(), display=shown.append):
        analysis["timelines"](analysis["plot_rows"](data), times, None, True, None)
    if analysis["STUDY"] == "failure":
        assert len(shown) == 1 and len(shown[0].axes) == 2
        for panel in shown[0].axes:
            assert panel.get_legend_handles_labels()[1] == ["Forget-IT", "Shabdiz"]
            assert any(list(line.get_xdata()) == [12.25] for line in panel.lines)
        return
    assert len(shown) == 1 and len(shown[0].axes) == 1  # No separate IT-HS panel.
    labels = shown[0].axes[0].get_legend_handles_labels()[1]
    assert [label for label in labels if label in analysis["NAMES"].values()] == ["Forget-IT", "Shabdiz"]


def check(platform, studies):
    label = "GCP" if platform == "gcp" else "Local"
    runs = cells(f"Run{label}.ipynb")
    reports = cells(f"PostProcess{label}.ipynb")
    count = 0
    for study, run, report in zip(studies, runs, reports, strict=True):
        if platform == "gcp" or study == "communication":
            assert "EXECUTE = False" in run or "EXECUTE = RESUME = False" in run
        state = offline(run.replace("EXECUTE = True", "EXECUTE = False", 1))
        expected = expected_plan(study, platform)
        assert state["trials"] == expected, study
        assert all(t["input_window_batches"] == 14 for t in expected)
        assert state["plan"](dict(state["OPTIONS"], input_window_batches=2)) == expected_plan(
            study, platform, input_window_batches=2)
        for invalid in (0, -1, 1.5, True, 1000001):
            try:
                state["plan"](dict(state["OPTIONS"], input_window_batches=invalid))
            except ValueError as exc:
                assert "input_window_batches" in str(exc)
            else:
                raise AssertionError("Invalid replica input window accepted")
        assert len(state["result"]) == len(expected)
        count += len(expected)
        for trial in expected:
            hosts = [f"127.0.0.{i+1}" for i in range(trial["replicas"])]
            clients = [f"127.1.0.{i+1}" for i in range(trial["active_clients"]-1)]
            assert state["config"](trial, hosts, clients) == config(trial, hosts, clients)
        if platform == "gcp":
            assert state["CLOUD"]["workers"] == 48 and state["CLOUD"]["boot_disk"] == 20
            compile(state["REMOTE_RUNNER"], "remote.py", "exec")
            check_gcp_source(state)
            check_gcp_commands(state["Fleet"])
        analysis = offline(report)
        assert analysis["DPI"] == 150 and all(x > 0 for x in analysis["FIGSIZE"])
        assert "STYLE" in analysis and "# ---- Edit the plots here ----" in report
        if platform == "gcp":
            assert set(analysis["PROTOCOLS"]) <= set(analysis["NAMES"])
            analysis["PROTOCOLS"] = list(analysis["NAMES"])
        assert (analysis["STUDY"], analysis["PLATFORM"]) == (study, platform)
        assert analysis["summary"] is None  # The temporary directory has no sessions.
        check_plot_protocols(analysis, expected)
        check_results(state, analysis)
        if platform == "local":
            check_local_study(study, state, analysis)
        elif study == "client_vms":
            check_client_vms(state, analysis)
        elif study == "outstanding":
            check_window_selection(state, analysis)
            check_load_overview(analysis)
        elif study == "outstanding_four_regions":
            check_four_region_calibration(state, analysis)
        elif study in ("size", "size_four_regions"):
            check_size_sweep(state, analysis)
        elif study.startswith("collection_"):
            check_collection_detail(analysis, expected)
    print(f"Verified {label} notebooks, {len(studies)} studies and {count} planned trials")


if __name__ == "__main__":
    # Initialize third-party plotting packages before blocking subprocesses in previews.
    import matplotlib.pyplot
    import pandas
    import IPython.display

    original = Path.cwd()
    with tempfile.TemporaryDirectory() as tmp:
        try:
            os.chdir(tmp)
            assert list(LOCAL) == ["throughput", "failure", "collection_rounds", "memory", "pipeline"]
            check("local", [*LOCAL, "delay", "communication"])
            check_gcp_commands(Fleet)
            check("gcp", GCP)
            assert not list(Path(tmp).iterdir())
        finally:
            os.chdir(original)
