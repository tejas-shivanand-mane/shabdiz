"""Run every GCP experiment cell with real benchmark processes on loopback.

Run after make. Replace the GitHub download and GCE commands with local
fixtures. Each study fails once between cases, resumes, and verifies logs.
"""
import json
import os
import re
from pathlib import Path
import shutil
import tempfile
from unittest.mock import patch

import pandas as pd

from cloud_loopback import Loopback, make_source
from notebooks import cells, offline
from scripts.studies import GCP

CASES = {
    "client_vms": dict(protocols=["pbft_fixed"], client_vms=[1, 2], outstanding=[400]),
    "outstanding": dict(protocols=["shabdiz"], client_vms=2, outstanding=[200, 400]),
    "size": dict(protocols=["pbft_fixed"], sizes=[4, 7]),
    "outstanding_four_regions": dict(protocols=["shabdiz"], outstanding=[400, 600]),
    "size_four_regions": dict(protocols=["tetrabft"], sizes=[4, 7], placements=["contiguous"], repeats=1),
    "delay": dict(protocols=["shabdiz"], delays=[0, 5], repeats=1),
    "failure": dict(protocols=["tetrabft"], loads=[(4, 2, 25)], crashes=[(1, 1)], lead=4),
    "communication": dict(protocols=["pbft_rotating", "shabdiz"]),
    "collection_rounds": dict(rounds=[0, 2], after=1),
    "collection_latency": dict(rounds=[2], after=1, remotes=["us-west1-b", "europe-west3-c"]),
    "collection_size": dict(sizes=[7, 4], rounds=[2], after=1),
    "memory": dict(scenarios=["normal_pruning", "never_pruned"], window=(30, 500, 20)),
}


def exercise(source, revision, root, runner, study):
    state = offline(runner)
    assert state["STUDY"] == study and state["RESUME"] is False
    state["OPTIONS"].update(sizes=[4], duration=4, start=0, end=4, lead=1)
    state["OPTIONS"].update(CASES[study])
    state["CLOUD"].update(project="mock", install_deps=False)
    launches = []

    def archive(path):
        path.write_bytes(b"mock")
        shutil.copy(source / "main.bundle", path.with_name("main.bundle"))
        return revision, "test"

    class LocalFleet(state["Fleet"]):
        compute = Loopback.compute

        def __enter__(self):
            shutil.copytree(source / "image", self.root / "image")
            super().__enter__()
            self.image = f"image-{len(launches)}"
            launches.append(self)
            return self

        def __call__(self, t, folder, roles=None):
            if len(launches) == 1 and t["trial"] == 2:
                if study == "client_vms":
                    # The second point must reuse the four replicas and the first client.
                    assert len(self.history) == 6 and len(self.fleet) == 5
                    assert [vm["role"] for vm in self.history if vm["state"] == "deleted"] == ["load-1"]
                raise RuntimeError("Injected role failure")
            super().__call__(t, folder, roles)
            if study == "failure":
                # Simulate a GCP wall clock reporting the crash 1 ms early.
                origin = json.loads((folder / "client.json").read_text())["client_start_ms"]
                log = folder / "1.log"
                log.write_text(re.sub(r"(\[CRASH\].*?unix_ms=)\d+",
                                      lambda m: m[1] + str(origin + 999), log.read_text()))

    run = runner.split("# ---- Run this cell ----")[1]
    with patch.dict(state, RESULTS=root, archive_main=archive, Fleet=LocalFleet, EXECUTE=True), \
            patch("shutil.which", return_value="mock"):
        try:
            exec(run, state)
        except RuntimeError as exc:
            assert str(exc) == "Injected role failure", exc
        else:
            raise AssertionError("Failure hidden")
        a, b = state["trials"]
        first, second = [root / "gcp" / study / state["case_path"](t) / "repeat-01" for t in (a, b)]
        assert (second / "failed.json").exists()
        before = (first / "verified.json").read_bytes()
        state["RESUME"] = True
        exec(run, state)
        assert len(state["trials"]) == 1 and state["trials"][0]["trial"] == 1
        assert (first / "verified.json").read_bytes() == before
        assert (second / "verified.json").exists() and not (second / "failed.json").exists()
        exec(run, state)
        assert not state["trials"] and len(launches) == 2
        assert all(vm["state"] == "deleted" for fleet in launches for vm in fleet.history)


def check_reports(root):
    for study, cell in zip(GCP, cells("PostProcessGCP.ipynb"), strict=True):
        folder = root / "gcp" / study
        figures = []
        namespace = offline(cell.replace('RESULTS = "results"', 'RESULTS = "no-results"'))
        if study == "collection_latency":
            namespace["REGIONS"] = ["us-west1", "europe-west3"]
        formats = ("png", "pdf") if study == "communication" else ()
        with patch.dict(namespace, FORMATS=formats, display=figures.append, PROTOCOLS=list(namespace["NAMES"])):
            summary = namespace["analyze"](folder)
        assert len(summary) == 2
        data = pd.read_csv(folder / "analysis/summary.csv")
        assert len(data) == 2 and data.comparison_group.nunique() == 2
        trials = pd.read_csv(folder / "analysis/trials.csv")
        assert (trials.input_window_batches == 14).all() and (data.input_window_batches == 14).all()
        assert (trials.real_proposals + trials.empty_proposals == trials.proposals).all()
        if study == "communication":
            assert (data.bytes_per_committed_txn > 0).all()
            assert (data.messages_per_committed_txn - data.total_messages / data.committed_transactions).abs().max() < 1e-9
            assert [ax.get_xlabel() for ax in figures[0].axes] == ["(a) Bytes", "(b) Messages"]
            assert (data.total_bytes == data.proposal_bytes + data.voting_bytes +
                    data.recovery_bytes + data.control_bytes).all()
        if study == "client_vms":
            assert set(data.active_clients) == {1, 2} and set(data.in_flight) == {400}
            assert list(figures[0].axes[0].lines[0].get_xdata()) == [1, 2]
        if study == "outstanding":
            assert set(data.active_clients) == {2} and set(data.in_flight) == {200, 400}
            assert list(figures[0].axes[0].lines[0].get_xdata()) == [200, 400]
        if study == "outstanding_four_regions":
            assert list(figures[0].axes[0].lines[0].get_xdata()) == [400, 600]
            assert set(data.slots_per_thread) == {50, 75}
            assert not data.load_candidate.any()  # Each mock deployment has just one load.
            assert trials.delayed_frames.eq(0).all()
        if study == "size_four_regions":
            assert (trials.real_proposals == trials.executed_batches).all()
            assert (trials.empty_proposals >= 3).all()
        if study == "delay":
            assert set(data.delay_ms) == {0, 5}
            assert (data.observed_delay_ms >= data.delay_ms).all()
            assert (trials.delayed_frames > 0).equals(trials.delay_ms > 0)
        seconds = pd.read_csv(folder / "analysis/seconds.csv")
        assert trials.trial.is_unique and set(seconds.trial) == set(trials.trial) == {1, 2}
        assert list(seconds.groupby("trial").size()) == [4, 4]
        if study.startswith("collection_"):
            # One row per trial with two shared scales.
            detail, = figures
            rate, latency, next_rate, next_latency = detail.axes
            labels = {"collection_rounds": ["Control", "2 rounds"],
                      "collection_latency": ["us-west1", "europe-west3"],
                      "collection_size": ["n=4", "n=7"]}
            assert [rate.texts[0].get_text(), next_rate.texts[0].get_text()] == labels[study]
            assert rate.get_ylim() == next_rate.get_ylim()
            assert latency.get_ylim() == next_latency.get_ylim()
            continue
        if study == "failure":
            events = pd.read_csv(folder / "analysis/events.csv")
            assert set(events.crash_mode) == {"non_leader", "leader"}
            assert events.wall_elapsed_ms.eq(999).all() and events.timing_source.eq("steady").all()
            assert (events.replica_elapsed_us >= 1_000_000).all() and (events.observed_s > 0).all()
            assert (events.role == events.crash_mode).all() and (events.delay_ms >= 0).all()
            assert (events.leader == events.replica).equals(events.role == "leader")
            assert (trials.post_crash_ops_sec > 0).all()
            # The simulated resume uses a new image. Keep both comparisons separate.
            assert len(figures) == 4 and all(len(fig.axes) == 1 for fig in figures)
            continue
        assert len(figures) == {"communication": 1, "memory": 6, "outstanding": 3, "outstanding_four_regions": 3}.get(study, 2)
        if study == "communication":
            assert all(len(fig.axes[0].get_yticklabels()) == 2 for fig in figures)
            plots = {p.relative_to(folder / "analysis").as_posix() for p in (folder / "analysis").rglob("*")
                     if p.suffix in (".pdf", ".png")}
            assert plots == {f"communication_per_committed_txn.{ext}" for ext in formats}
        elif study in ("client_vms", "outstanding", "size", "size_four_regions", "outstanding_four_regions", "delay"):
            assert all(len(fig.axes[0].lines) == 1 and len(fig.axes[0].lines[0].get_xdata()) == 2
                       for fig in figures)
        else:
            assert all(len([line for line in fig.axes[0].lines if len(line.get_xdata()) >= 4]) == 2
                       for fig in figures[:2])
        if study == "memory":
            assert all(len(fig.axes[0].lines) == 2 for fig in figures[2:])
        print("Verified combined plots", study)


def run(root):
    source = root / "source"
    source.mkdir()
    revision = make_source(source)
    for study, runner in zip(GCP, cells("RunGCP.ipynb"), strict=True):
        exercise(source, revision, root, runner, study)
        print("Verified resume and cleanup", study)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        original = Path.cwd()
        try:
            os.chdir(root)
            run(root)
            check_reports(root)
        finally:
            os.chdir(original)
