"""Exercise GCE orchestration on loopback. No gcloud or Google account required.

Run from a clean checkout after make. Substitute only cloud transport, provisioning
and compilation on fake hosts. Use real role archives, TLS, processes and clocks.
"""
from pathlib import Path
import json
import shutil
import subprocess
import sys
import tempfile
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts.cloud import Fleet
from scripts.records import check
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
            shutil.copy(args[1], self.root/args[2].split("@")[1].split(":")[0]/"work")
            return
        assert args[0]=="ssh"
        work = self.root/args[1].split("@")[1]/"work"
        cmd = flag("command").replace(self.base, str(work))
        if "timedatectl" in cmd:
            work.mkdir()
            return
        cmd = cmd.replace("make -j2", "mkdir build && cp " + str(ROOT/"build/bench") + " build/")
        return subprocess.run(["bash", "-c", cmd], check=True, **kw)


def exercise(root, trials, revision):
    # Keep the loopback test offline and use the source matching the local binary.
    subprocess.run(["git", "archive", "--format=tar.gz", "-o", root/"source.tar.gz", revision,
                    "src", "Makefile", "scripts/remote.py"], cwd=ROOT, check=True)
    with patch("scripts.cloud.shutil.which", return_value="dummy"):
        runner = Loopback(root, project="mock", install_deps=False)
    with runner as launch:
        for t in trials:
            folder = root/f"trial-{t['trial']:04d}"
            folder.mkdir()
            launch(t, folder)
            report = check(folder, t)
            assert report["verified_replicas"] == t["replicas"]-len(t["events"])
            hosts = json.loads((folder/"hosts.json").read_text())
            assert len(hosts) == t["replicas"] + t["active_clients"]
            for role, vm in launch.fleet.items():
                saved = root/vm["name"]/"work"/folder.name/"keys"
                assert len(list(saved.rglob("key.pem"))) == int(role in hosts)
            print("Verified", t["study"], t["mode"], t["active_clients"], t["events"])
    assert all(vm["state"] == "deleted" for vm in runner.history)
    if "client_pool_zones" in trials[0]:
        assert len(runner.history) == trials[0]["replicas"] + len(trials[0]["client_pool_zones"])


if __name__ == "__main__":
    revision = subprocess.check_output(["git","rev-parse","HEAD"], cwd=ROOT, text=True).strip()
    if len(sys.argv)>1:
        revision = sys.argv[1]
    options = dict(sizes=[4], duration=4, start=0, lead=2, iths_delta_ms=30)
    for study, overrides in [
        ("size_two_regions", dict(sizes=[4,7], duration=2, lead=1,
                                  protocol_loads={"forget_it": (2,2,75)})),
        ("load", dict(loads=[(1,1,100),(2,2,75)], protocols=["shabdiz","iths"])),
        ("failure", dict(crashes=[(1,1)],lead=4)),
        ("reads", dict(ratios=[40,100], protocols=["pbft_fixed"], end=3)),
        ("collection_latency",dict(remotes=["europe-west3-c","us-west1-b"],after=2, lead=0)),
        ("memory", dict(scenarios=["pause_pruning"],window=(30,500,20),lead=0))]:
        with tempfile.TemporaryDirectory() as tmp:
            try:
                exercise(Path(tmp), plan(study,"gcp",**{**options,**overrides}), revision)
            except Exception:
                for path in Path(tmp).rglob("trial-*/*.log"):
                    print(path.name, path.read_text()[-400:])
                raise
