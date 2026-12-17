"""Run every notebook cell offline and check its plan against the CLI implementation."""

import ast
from contextlib import redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import sys
import tempfile
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ.setdefault("MPLBACKEND", "Agg")
from scripts.studies import BASELINES, GCP, LOCAL, config, plan


def cells(filename):
    book = json.loads((ROOT / filename).read_text())
    assert book["nbformat"] == 4
    assert len({c["id"] for c in book["cells"]}) == len(book["cells"])
    for cell in book["cells"]:
        if cell["cell_type"] != "code":
            continue
        assert not cell["outputs"] and cell["execution_count"] is None
        source = "".join(cell["source"])
        assert "scripts/" not in source and "sys.path" not in source
        for node in ast.walk(ast.parse(source)):
            if isinstance(node, ast.ImportFrom):
                assert node.level == 0 and node.module.split(".")[0] != "scripts"
            if isinstance(node, ast.Import):
                assert all(name.name.split(".")[0] != "scripts" for name in node.names)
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
    assert all(t["replicas"] == 4 for t in trials)
    assert state["TIMELINE"] == analysis["TIMELINE"]
    if study in ("throughput", "failure"):
        assert state["TIMELINE"]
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


def check_results(state, analysis):
    """Exercise the actual folder setup twice without launching any roles."""
    platform, study = state["PLATFORM"], state["STUDY"]
    assert analysis["root"] == Path.cwd() / "results" / platform / study

    def archive(path):
        path.write_bytes(b"fresh source")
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
        with patch.dict(state, RESULTS=base, archive_main=archive):
            for count in (2, 1):
                trials = state["trials"][:count]
                if platform == "local":
                    root, _ = state["new_session"](source, trials)
                else:
                    root = state["new_session"](trials)
                    assert (root / "source.tar.gz").read_bytes() == b"fresh source"
                assert root == expected
                manifest = json.loads((root / "manifest.json").read_text())
                assert len(manifest["trials"]) == len(trials)
                if count == 2:
                    (root / ".old").touch()
                    for name in ("analysis", "trial-0002", "20260101-000000-000000"):
                        (root / name).mkdir()
                        (root / name / "old.csv").touch()
        files = {"manifest.json", "source.tar.gz"} if platform == "gcp" else {"manifest.json"}
        assert {p.name for p in expected.iterdir()} == files
        assert all(p.exists() for p in keep)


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
    try:
        analysis["paired"](pd.DataFrame(rows[1:]))
    except ValueError as exc:
        assert "Missing matching pipeline trial" in str(exc)
    else:
        raise AssertionError("Incomplete pair accepted")


def check(platform, studies):
    label = "GCP" if platform == "gcp" else "Local"
    runs = cells(f"Run{label}.ipynb")
    reports = cells(f"PostProcess{label}.ipynb")
    count = 0
    for study, run, report in zip(studies, runs, reports, strict=True):
        if platform == "gcp":
            assert "EXECUTE = False" in run
        state = offline(run.replace("EXECUTE = True", "EXECUTE = False", 1))
        expected = plan(study, platform)
        assert state["trials"] == expected, study
        assert len(state["result"]) == len(expected)
        count += len(expected)
        for trial in expected:
            hosts = [f"127.0.0.{i+1}" for i in range(trial["replicas"])]
            clients = [f"127.1.0.{i+1}" for i in range(trial["active_clients"]-1)]
            assert state["config"](trial, hosts, clients) == config(trial, hosts, clients)
        if platform == "gcp":
            compile(state["REMOTE_RUNNER"], "remote.py", "exec")
            check_gcp_source(state)
        analysis = offline(report)
        assert (analysis["STUDY"], analysis["PLATFORM"]) == (study, platform)
        assert analysis["summary"] is None  # The temporary directory has no sessions.
        check_results(state, analysis)
        if platform == "local":
            check_local_study(study, state, analysis)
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
            check("local", LOCAL)
            check("gcp", GCP)
            assert not list(Path(tmp).iterdir())
        finally:
            os.chdir(original)
