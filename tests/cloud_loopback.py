"""Exercise GCE orchestration on loopback. No gcloud or Google account required.

Run from a clean checkout after make. Substitute only cloud transport, provisioning
and compilation on fake hosts. Use real role archives, TLS, processes and clocks.
"""
from pathlib import Path
import json
import shutil
import subprocess
import sys
import tarfile
import tempfile
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts.cloud import Fleet
from scripts.records import check
from scripts.results import prepare_run, result_groups, start_trial
from scripts.studies import plan


class Loopback(Fleet):
    def compute(self, *args, **kw):
        def flag(name):
            return args[args.index("--"+name)+1]

        if args[0]=="images":
            return subprocess.CompletedProcess(args, 0, '{"name":"local-image"}')
        if args[0]=="instances":
            vm = self.root/args[2]
            if args[1]=="create":
                vm.mkdir()
                # Simulate the older main checkout baked into the VM image.
                subprocess.run(["git", "clone", "-q", "-b", "main", self.root/"image", vm/"shabdiz"],
                               check=True)
                (vm/"info").write_text(json.dumps(dict(labels={"shabdiz-run":flag("labels").split("=")[1]},
                    machineType=flag("machine-type"),
                    networkInterfaces=[dict(networkIP="127.0.42."+args[2].split("-")[-1])])))
            elif args[1]=="describe":
                return subprocess.CompletedProcess(args, 0, (vm/"info").read_text())
            else:
                assert args[1]=="delete"
                shutil.rmtree(vm)
            return
        if args[0]=="scp":
            host, destination = args[2].split("@")[1].split(":")
            assert destination == self.repo_dir + "/build/gcp/"
            shutil.copy(args[1], self.root/host/"shabdiz/build/gcp")
            return
        assert args[0]=="ssh"
        work = self.root/args[1].split("@")[1]/"shabdiz"
        cmd = flag("command").replace(self.repo_dir, str(work))
        if "timedatectl" in cmd:
            return
        cmd = cmd.replace("make -B -j2 build/bench_failure", "cp " + str(ROOT/"build/bench_failure") + " build/")
        cmd = cmd.replace("make -B -j2", "cp " + str(ROOT/"build/bench") + " build/")
        if "tar xzf" in cmd:
            assert not (work/"build/gcp/keys").exists()
            with tarfile.open(next((work/"build/gcp").glob("*.tgz"))) as bundle:
                assert len([name for name in bundle.getnames() if name.endswith("/key.pem")]) == 1
        return subprocess.run(["bash", "-c", cmd], check=True, **kw)


def git(repo, *args):
    return subprocess.check_output(["git", "-c", "user.name=Test", "-c", "user.email=test@example.org",
                                    *args], cwd=repo, text=True).strip()


def make_source(root, revision=None):
    # Create a local main history so the real VM update works offline, even in shallow clones.
    image = root/"image"
    git(root, "init", "-q", "-b", "main", image)
    (image/"Makefile").write_text("# previous image\n")
    git(image, "add", "Makefile")
    git(image, "commit", "-qm", "VM image")
    source = root/"source"
    git(root, "clone", "-q", "-b", "main", image, source)
    if revision:
        git(ROOT, "archive", "--format=tar", "-o", root/"source.tar", revision,
            "src", "Makefile", "scripts/remote.py")
        subprocess.run(["tar", "xf", root/"source.tar", "-C", source], check=True)
    else:
        shutil.copytree(ROOT/"src", source/"src")
        shutil.copy(ROOT/"Makefile", source)
        (source/"scripts").mkdir()
        shutil.copy(ROOT/"scripts/remote.py", source/"scripts")
    git(source, "add", "src", "Makefile", "scripts/remote.py")
    git(source, "commit", "-qm", "Current main")
    current = git(source, "rev-parse", "HEAD")
    git(source, "bundle", "create", root/"main.bundle", "refs/heads/main")
    return current


def exercise(study_root, trials, revision):
    root = prepare_run(study_root, trials)
    current = make_source(root, revision)
    (root/"manifest.json").write_text(json.dumps(dict(
        revision=current, benchmark_version=12, study=trials[0]["study"], platform="gcp",
        source_sha256="test", created_utc="test", modified=False, trials=trials)))
    with patch("scripts.cloud.shutil.which", return_value="dummy"):
        runner = Loopback(root, project="mock", install_deps=False)
    with runner as launch:
        for t in trials:
            folder = start_trial(study_root, t, launch)
            launch(t, folder)
            report = check(folder, t)
            assert report["verified_replicas"] == t["replicas"]-len(t["events"])
            hosts = json.loads((folder/"hosts.json").read_text())
            assert len(hosts) == t["replicas"] + t["active_clients"]
            assert len({vm["ip"] for vm in hosts.values()}) == len(hosts)
            for i, zone in enumerate(t["replica_zones"], 1):
                vm = hosts[str(i)]
                assert vm["role"] == str(i) and vm["zone"] == zone
                assert f"replica {i} {vm['ip']} " in (folder/"run.conf").read_text()
            for role, vm in launch.fleet.items():
                checkout = root/vm["name"]/"shabdiz"
                assert git(checkout, "rev-parse", "HEAD") == current == vm["revision"]
                assert git(checkout, "branch", "--show-current") == "main"
                assert (checkout / "build" / ("bench_failure" if t.get("crash_mode") else "bench")).is_file()
                assert not list((checkout/"build/gcp").glob("*.tgz"))
                assert not (checkout/"build/gcp/keys").exists()
            print("Verified", t["study"], t["mode"], t["active_clients"], t["events"])
    assert all(vm["state"] == "deleted" for vm in runner.history)
    groups = result_groups(study_root, "gcp", trials[0]["study"])
    assert len(groups) == 1 and len(groups[0]["folders"]) == len(trials)
    if "client_pool_zones" in trials[0]:
        assert len(runner.history) == trials[0]["replicas"] + len(trials[0]["client_pool_zones"])


if __name__ == "__main__":
    revision = sys.argv[1] if len(sys.argv)>1 else None
    options = dict(sizes=[4], duration=4, start=0, lead=2, iths_delta_ms=30)
    for study, overrides in [
        ("size_four_regions", dict(sizes=[4,7], duration=2, end=2, lead=1, repeats=1,
                                  placements=["alternating", "contiguous", "randomized"],
                                  protocols=["tetrabft"], loads=[(2,2,75)])),
        ("delay", dict(delays=[0, 5], duration=2, end=2, lead=1, repeats=1, protocols=["shabdiz"])),
        ("load", dict(loads=[(1,1,100),(2,2,75)], protocols=["shabdiz","iths"])),
        ("failure", dict(crashes=[(1,1)],lead=4)),
        ("reads", dict(ratios=[40,100], protocols=["pbft_fixed"], end=3)),
        ("collection_latency",dict(remotes=["europe-west3-c","us-west1-b"],after=2, lead=0)),
        ("memory", dict(scenarios=["pause_pruning"],window=(30,500,20),lead=0))]:
        with tempfile.TemporaryDirectory() as tmp:
            try:
                exercise(Path(tmp), plan(study,"gcp",**{**options,**overrides}), revision)
            except Exception:
                for path in Path(tmp).rglob("repeat-*/*.log"):
                    print(path.name, path.read_text()[-400:])
                raise
