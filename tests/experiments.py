"""Check the default experiment plans and exercise validation with short local processes."""
import json
from pathlib import Path
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts.analysis import analyze
from scripts.experiments import run
from scripts.results import case_path, prepare_run, results_folder
from scripts.studies import BASELINES, GCP, LOCAL, plan, config
from scripts.records import verify_collection, verify_communication, verify_crashes


def expect_rejection(action):
    try:
        action()
    except ValueError:
        return
    raise AssertionError("Invalid trial accepted")


def plans():
    cloud = {s:plan(s,"gcp") for s in GCP}
    assert {k:len(v) for k,v in cloud.items()} == dict(client_vms=8,outstanding=24,size=10,
        outstanding_four_regions=9, size_four_regions=3,failure=2,communication=9,
        collection_rounds=5,collection_latency=5,collection_size=4,memory=4,delay=32)
    assert [t["collection_rounds"] for t in cloud["collection_rounds"]] == [0, 5, 50, 100, 300]
    vm, sweep = cloud["client_vms"], cloud["outstanding"]
    assert [t["active_clients"] for t in vm] == [8]*4 + [4]*4
    assert {t["in_flight"] for t in vm} == {800}
    assert [t["in_flight"] for t in sweep[::4]] == [200, 400, 600, 800, 1000, 1200]
    assert {t["active_clients"] for t in sweep} == {4}
    for study in (vm, sweep):
        assert all(t["replicas"] == 16 and t["threads_per_client"] == 2 for t in study)
        assert {t["mode"] for t in study} == {"shabdiz", "forget_it", "tetrabft", "simple_it"}
        assert len(set(map(case_path, study))) == len(study)
    for name in ("client_vms", "outstanding", "outstanding_four_regions"):
        for invalid in (dict(outstanding=[802]), dict(outstanding=[]), dict(outstanding=[800,800]),
                        dict(threads_per_client=0), dict(protocol_loads={"shabdiz": (1,2,100)})):
            expect_rejection(lambda:plan(name, "gcp", **invalid))
    expanded = plan("client_vms", "gcp", client_vms=[2,4,8], outstanding=[400,800], repeats=2)
    assert len(expanded) == 48 and len(set(map(case_path, expanded))) == 24
    assert [t["active_clients"] for t in expanded] == [8]*16 + [4]*16 + [2]*16
    assert [t["trial"] for t in expanded] == list(range(1,49))
    assert plan("client_vms", "gcp", sizes=[49])[0]["replicas"] == 49
    assert plan("outstanding", "gcp", client_vms=8, outstanding=[400,800])[0]["client_threads"] == 16
    # The legacy load plan remains available to CLI callers.
    assert [t["in_flight"] for t in plan("load","gcp")] == [100,150,200,300,400,500]
    assert [t["replicas"] for t in cloud["size"][::2]] == [49,31,16,7,4]
    pilot = cloud["size_four_regions"]
    assert [t["mode"] for t in pilot] == ["shabdiz", "forget_it", "tetrabft"]
    assert {t["placement_id"] for t in pilot} == {"randomized_seed42"}
    zones = ["us-central1-c", "us-west1-b", "us-east1-b", "us-east4-a"]
    for t in pilot:
        assert t["placement_zones"] == zones
        assert t["replica_zones"] == pilot[0]["replica_zones"]
        assert t["replica_zones"][0] == zones[0]
        assert [t["replica_zones"].count(z) for z in zones] == [4] * 4
        assert t["repeat"] == 1 and t["replica_delay_us"] == 0
    for invalid in (dict(regions=zones[:3]), dict(regions=zones + ["us-east5-a"]),
                    dict(regions=zones[:3]+["us-west1-c"]), dict(zone_suffixes=["b"]*3),
                    dict(regions=zones[:3]+["typo"]), dict(placements=["bad"]),
                    dict(placement_seed=-1), dict(replica_zones=zones*4)):
        expect_rejection(lambda: plan("size_four_regions", "gcp", **invalid))
    assert plan("size_four_regions", "gcp", regions=zones) == pilot
    for i in range(4):
        letters = ["c", "b", "b", "a"]
        letters[i] = "d"
        other = plan("size_four_regions", "gcp", zone_suffixes=letters)[0]
        assert case_path(other) != case_path(pilot[0])
    calibration = cloud["outstanding_four_regions"]
    assert len(set(map(case_path, calibration))) == 9
    assert [t["in_flight"] for t in calibration] == [400]*3 + [600]*3 + [800]*3
    assert all(t["active_clients"] == 4 and t["threads_per_client"] == 2 for t in calibration)
    # The midpoint must reproduce the size study, including seed, host order and client load.
    for a, b in zip(calibration[3:6], pilot, strict=True):
        assert dict(a, study=b["study"], trial=b["trial"]) == b
    assert plan("outstanding_four_regions", "gcp", regions=zones) == calibration
    expect_rejection(lambda: plan("outstanding_four_regions", "gcp", regions=zones[:2]))
    for t in pilot + cloud["delay"]:
        assert (t["replicas"], t["in_flight"], t["input_window_batches"]) == (16, 600, 14)
        assert (t["start"], t["end"], t["duration"], t["lead"]) == (90, 150, 160, 45)
        assert t["client_zones"] == ["us-central1-c"] * (4 if t["study"] == "size_four_regions" else 2)
    assert [t["replica_delay_us"] for t in cloud["delay"][:16:2]] == [0,5000,10000,15000,15000,10000,5000,0]
    for invalid in [dict(delays=d) for d in ([], [0,0], [.5,.5001], [.0001], [-1], [True], [1001])] + [
            dict(client_zones=["us-west1-b"]*2), dict(replica_zones=["us-west1-b"]*16)]:
        expect_rejection(lambda: plan("delay", "gcp", **invalid))
    split = plan("size_two_regions", "gcp", placements=["alternating"], sizes=[49,31,16,7,4],
                 protocols=["forget_it","shabdiz","shabdiz_off"], loads=[(1,2,100)], repeats=1)
    assert [t["replicas"] for t in split[::3]] == [49,31,16,7,4]
    assert [t["mode"] for t in split[:3]] == ["forget_it","shabdiz","shabdiz_off"]
    for t in split:
        assert t["replica_zones"] == (["us-central1-c","us-west1-b"] * 25)[:t["replicas"]]
        assert t["client_pool_zones"] == t["client_zones"] == ["us-central1-c"]
        assert t["in_flight"] == 200 and t["replica_delay_us"] == 0
    for invalid in [dict(regions=("us-west1","us-west1")), dict(regions=("us-west1-b","us-west1")),
                    dict(zone_suffixes=("a",)), dict(replica_zones=["us-central1-c"]*49),
                    dict(protocol_loads={"typo": (1,2,100)}), dict(sizes=[49,31,31]),
                    dict(placements=[]), dict(placements=["typo"]), dict(placements=["contiguous"]*2),
                    dict(placement_seed=-1), dict(placement_seed=True)]:
        expect_rejection(lambda:plan("size_two_regions","gcp",**invalid))
    assert [t["replicas"] for t in cloud["collection_size"]] == [24,16,8,4]
    assert [t["crash_mode"] for t in cloud["failure"]] == ["non_leader", "leader"]
    assert len(set(map(case_path, cloud["failure"]))) == 2
    for bad in ([], [(1, 1), (1, 2)], [(2, 1), (1, 2)], [(1, 1), (2, 1)]):
        expect_rejection(lambda: plan("failure", "gcp", crashes=bad))
    for bad in ([], ["unknown"], ["leader", "leader"]):
        expect_rejection(lambda: plan("failure", "local", crash_modes=bad))
    assert cloud["failure"][0]["events"] == [(100,5),(120,6),(140,7)]
    assert {(t["start"],t["end"],t["duration"]) for t in cloud["communication"]} == {(110,150,210)}
    assert all(t["replica_zones"]==["us-west1-b"]*5+[t["remote"]]*5 for t in cloud["collection_latency"])
    assert {t["memory_scenario"] for t in cloud["memory"]} == {
        "drop_votes","normal_pruning","pause_pruning","never_pruned"}
    assert all(plan(key,"local") for key in LOCAL)
    expect_rejection(lambda:plan("failure","gcp",sizes=[7]))
    expect_rejection(lambda:plan("size","local",sizes=[8]))
    assert plan("load","local",loads=[(3,1,100)])[0]["active_clients"] == 3
    expect_rejection(lambda:plan("reads","gcp",ratios=[101]))
    print(f"Verified {sum(map(len,cloud.values()))} GCP trial definitions and all local plans")


def crash_checks():
    trial = plan("failure", "local", protocols=["shabdiz"], crashes=[(2, 1)],
                 start=0, duration=7, crash_modes=["leader"])[0]
    window = [dict(second=i, acked_ops=0 if i == 6 else 100) for i in range(1, 8)]
    line = "[CRASH] second=2 replica=1 unix_ms=5150 role=leader leader=1 slot=10 view=10"
    result, records = {}, {}
    legacy = trial.copy()
    del legacy["crash_clock"]
    verify_crashes(legacy, line, 1000, window, result, records)
    assert records["crashes"][0]["delay_ms"] == 2150
    assert result["post_crash_seconds"] == 2 and result["post_crash_ops_sec"] == 50
    assert result["post_crash_zero_seconds"] == 1
    for invalid in ["", line + "\n" + line, line.replace("5150", "2999"),
                    line.replace("5150", "7000"), line.replace("leader=1", "leader=2"),
                    line.replace("role=leader", "role=non_leader")]:
        expect_rejection(lambda: verify_crashes(legacy, invalid, 1000, window, {}, {}))

    # A replica wall clock 1 ms behind the deadline must not reject a real
    # on-time exit. Client 0 may detect the disconnect in a later bucket.
    event = line.replace("5150", "2999") + " replica_elapsed_us=2000027"
    seen = "[CLIENT_DISCONNECT] replica=1 elapsed_us=4150000"
    text = event + "\n" + seen
    verify_crashes(trial, text, 1000, window, result, records)
    e, = records["crashes"]
    assert e["wall_elapsed_ms"] == 1999 and e["delay_ms"] == .027
    assert e["observed_s"] == 4.15 and result["post_crash_ops_sec"] == 50
    for invalid in (line, event, text + "\n" + seen, text.replace("2000027", "1999999"),
                    text.replace("2000027", "6000000"), text.replace("role=leader", "role=non_leader"),
                    text.replace("4150000", "6100000")):
        expect_rejection(lambda: verify_crashes(trial, invalid, 1000, window, {}, {}))


def path_checks():
    def case(**options):
        return plan("load", "gcp", sizes=[16], **options)[0]

    old = case(protocols=["shabdiz"], loads=[(2, 2, 75)])
    other = case(protocols=["shabdiz"], loads=[(1, 2, 150)])
    assert old["in_flight"] == other["in_flight"] and case_path(old) != case_path(other)
    assert case_path(old) != case_path(dict(old, mode="shabdiz_off"))
    assert case_path(old) == Path("shabdiz/n16_load300_2x2x75_us-central1-c")
    assert case_path(old) == case_path(dict(old, input_window_batches=2))
    assert case_path(old) == case_path(dict(old, trial=42, repeat=2, duration=240))
    assert case_path(old) != case_path(dict(old, client_zones=["us-west1-a"] * 2))
    with tempfile.TemporaryDirectory() as tmp:
        root = results_folder(tmp, "gcp", "load")
        target = root / case_path(old)
        target.parent.mkdir(parents=True)
        outside = Path(tmp) / "other"
        outside.mkdir()
        (outside / "keep").touch()
        target.symlink_to(outside, target_is_directory=True)
        expect_rejection(lambda: prepare_run(root, [old]))
        target.unlink()
        target.parent.rmdir()
        target.parent.symlink_to(outside, target_is_directory=True)
        expect_rejection(lambda: prepare_run(root, [old]))
        assert (outside / "keep").is_file()


def communication_checks():
    for platform in ("local", "gcp"):
        trials = plan("communication", platform)
        assert [t["mode"] for t in trials] == BASELINES + ["shabdiz_off"]
        for t in trials:
            assert (t["replicas"], t["in_flight"], t["read_percent"]) == (10, 300, 0)
            assert "communication_counters on" in config(t, ["127.0.0.1"] * 10, [])
        expect_rejection(lambda: plan("communication", platform, crashes=[(1, 2)]))
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp)
        r = dict(executed_ops=100, acked_ops=50)
        for i in range(1, 11):
            log = folder / f"{i}.log"
            report = (f"[COMMUNICATION] replica={i} total_bytes=1000 total_messages=10 "
                      "proposal_bytes=200 voting_bytes=700 recovery_bytes=60 control_bytes=40\n")
            log.write_text(report)
        assert len(verify_communication(folder, t, r)) == 10
        assert r["total_messages"] == 100 and r["total_bytes"] == 10000
        assert r["messages_per_committed_txn"] == 1
        assert r["bytes_per_committed_txn"] == 100 and r["voting_bytes_per_committed_txn"] == 70
        for bad in ("", report * 2, report.replace("=60", "=59"), report.replace("replica=10", "replica=1")):
            log.write_text(bad)
            expect_rejection(lambda: verify_communication(folder, t, r))


def collection_checks():
    trial = dict(replicas=4, collection_rounds=3, collect_after_seconds=1, duration=5)
    def event(kind, view, replica):
        return f"[COLLECTION] unix_ms={view * 100} replica={replica} event={kind} view={view}\n"

    log = "[COLLECTION_TRIGGER] elapsed_us=1000000\n"
    for i in range(1, 5):
        log += event("trigger", 12, i) + event("armed", 15, i) + event("complete", 17, i)
    for view, leader in [(15, 3), (16, 4), (17, 1)]:
        log += event("collect", view, leader) + event("proposal", view, leader)
    result = {}
    verify_collection(trial, log, 0, result, {})
    assert result["observed_rounds"] == 3 and result["collection_trigger_s"] == 1
    assert result["first_collect_view"] == 15 and result["last_collect_view"] == 17
    control = dict(trial, collection_rounds=0)
    verify_collection(control, "", 0, result, {})
    assert result["observed_rounds"] == 0
    expect_rejection(lambda: verify_collection(control, log, 0, {}, {}))
    for bad in [
        log.replace("1000000", "999999"),
        log.replace("armed view=15", "armed view=14", 1),
        log.replace("trigger view=12", "trigger view=11", 1),
        log.replace(event("complete", 17, 1), ""),
        log.replace(event("collect", 16, 4), ""),
        log.replace("view=16", "view=18"),  # same count, gap
        log.replace("view=16", "view=15"),  # duplicate view
        log.replace(event("proposal", 16, 4), event("proposal", 16, 3)),
        log + event("collect", 18, 2) + event("proposal", 18, 2),
    ]:
        expect_rejection(lambda: verify_collection(trial, bad, 0, {}, {}))


def collection_process_checks():
    # A launch-relative timer would already have expired before these clients start.
    with tempfile.TemporaryDirectory() as tmp:
        path = run("collection_rounds", execute=True, results=tmp, rounds=[1, 7],
                   duration=4, after=1, lead=2, loads=[(2, 2, 75)])
        summaries = analyze("collection_rounds", session=path, show=False)
        assert set(summaries.observed_rounds) == {1, 7}
        for case in path.glob("*/*/repeat-01"):
            result = json.loads((case / "verified.json").read_text())
            assert 1 <= result["collection_trigger_s"] < 4
            assert 1 <= result["first_collect_s"] <= result["collection_complete_s"] < 4
            first = result["first_collect_view"]
            assert first == result["trigger_view"] + 3
            assert result["last_collect_view"] == first + result["observed_rounds"] - 1


def process_checks():
    with tempfile.TemporaryDirectory() as tmp:
        results = Path(tmp).resolve()
        path = run("communication", execute=True, results=tmp, protocols=["shabdiz"],
                   duration=3, start=0, sizes=[4])
        analyze("communication", session=path, show=False)
        result = json.loads(next(path.glob("*/*/repeat-01/verified.json")).read_text())
        assert result["bytes_per_committed_txn"] == result["total_bytes"] / result["executed_ops"]
        assert len(next(path.rglob("communication.csv")).read_text().splitlines()) == 5
        assert result["messages_per_committed_txn"] == result["total_messages"] / result["executed_ops"]
        assert (path / "analysis/bytes_per_committed_txn.pdf").is_file()
        assert (path / "analysis/messages_per_committed_txn.pdf").is_file()
        assert not (path / "analysis/total_messages.pdf").exists()
        previous = results/"local/failure/analysis/old.csv"
        previous.parent.mkdir(parents=True)
        previous.touch()
        run("failure",results=tmp,execute=False)
        assert previous.is_file()
        (results/"local/link").symlink_to(previous.parent, target_is_directory=True)
        expect_rejection(lambda:results_folder(tmp,"local","link"))
        expect_rejection(lambda:results_folder(tmp,"local","../local"))
        assert previous.is_file()
        path = run("failure",execute=True,results=tmp,protocols=["iths","shabdiz"],
                   sizes=[4],crashes=[(1,1)],duration=4,iths_delta_ms=20,loads=[(2,2,75)])
        assert path == results/"local/failure" and not previous.exists()
        summary = analyze("failure",results=tmp,show=False)
        assert (summary.post_crash_ops_sec>0).all()
        assert (path/"analysis/post_crash.csv").exists() and (path/"analysis/paired.csv").exists()
        folder = path/"iths"/"n4_load300_2x2x75_crash1at1_leader"/"repeat-01"
        result = json.loads((folder/"verified.json").read_text())
        assert result["verified_ids"]=="2,3,4" and result["active_clients"]==2
        assert result["post_crash_ops_sec"]==json.loads((folder/"client.json").read_text())["post_crash_ops_sec"]
        first = {p: p.stat().st_mtime_ns for p in folder.iterdir()}
        run("failure",execute=True,results=tmp,protocols=["shabdiz"],sizes=[4],
            crashes=[(1,1)],duration=4,iths_delta_ms=20,loads=[(2,2,75)])
        assert len(analyze("failure", results=tmp, show=False)) == 3
        assert (path/"analysis/paired.csv").exists()
        assert all(p.stat().st_mtime_ns == m for p, m in first.items())
        log = folder/"local.log"
        log.write_text(log.read_text().replace("[CLIENT_SEC]", "[MISSING]", 1))
        expect_rejection(lambda:analyze("failure",session=path,show=False))
        path = run("reads",execute=True,results=tmp,protocols=["shabdiz"],ratios=[40,100],
                   loads=[(2,2,75)],duration=3, start=0, end=2)
        assert path == results/"local/reads" and log.is_file()
        result = json.loads((path/"shabdiz/n4_load300_2x2x75_reads100/repeat-01/verified.json").read_text())
        assert result["confirmations_required"] == 2 and result["max_async_per_client"] == 150
        assert result["executed_ops"]==0 and result["reads_acked_total"]>0
        assert result["proposals"] == result["real_proposals"] == result["empty_proposals"] == 0
        assert result["empty_proposal_pct"] is None and result["pipeline_utilization_pct"] is None
        assert len(analyze("reads",session=path,window=(1,3),show=False))==2

        # Three clients cannot contribute identical shares of 100. Exercise
        # pipelining and f+1 confirmation after a crash with a single global drain target.
        path = run("failure", execute=True, results=tmp, protocols=["tetrabft"], sizes=[4],
                   crashes=[(1,1)], duration=4, start=0, loads=[(3,1,167)])
        report = json.loads(next((path/"tetrabft").glob("*/repeat-01/client.json")).read_text())
        assert report["verified_ids"] == "2,3,4" and report["batching"] == "leader_fifo"
        assert report["confirmations_required"] == 2 and report["max_async_per_client"] == 167
        assert 0 <= report["partial_ops"] < 100 and report["post_crash_ops_sec"] > 0


if __name__=="__main__":
    plans()
    collection_checks()
    collection_process_checks()
    crash_checks()
    communication_checks()
    path_checks()
    process_checks()
