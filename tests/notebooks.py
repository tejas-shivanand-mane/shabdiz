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
from scripts.studies import GCP, LOCAL, config, plan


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
        analysis = offline(report)
        assert (analysis["STUDY"], analysis["PLATFORM"]) == (study, platform)
        assert analysis["summary"] is None  # The temporary directory has no sessions.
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
            check("local", LOCAL)
            check("gcp", GCP)
            assert not list(Path(tmp).iterdir())
        finally:
            os.chdir(original)
