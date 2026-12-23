"""Provision a session-scoped GCE fleet and run exactly the archived revision."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import tarfile
import tempfile
import time

from .keys import generate
from .records import save
from .studies import config, crash_args, require

REPO_URL = "https://github.com/tejas-shivanand-mane/shabdiz.git"


def archive_main(archive):
    """Fetch GitHub main once per study, without touching the local working tree."""
    with tempfile.TemporaryDirectory() as source:
        subprocess.run(["git", "clone", "--bare", "--quiet", "--single-branch", "--branch", "main",
                        "--no-tags", REPO_URL, source], check=True)
        revision = subprocess.check_output(["git", "rev-parse", "refs/heads/main"],
                                           cwd=source, text=True).strip()
        # Send main to the existing VM checkouts without a separate GitHub fetch per VM.
        subprocess.run(["git", "bundle", "create", archive.with_name("main.bundle"), "refs/heads/main"],
                       cwd=source, check=True)
        subprocess.run(["git", "archive", "--format=tar.gz", "-o", archive, revision,
                        "src", "Makefile", "scripts/remote.py"], cwd=source, check=True)

    # Hash the archived benchmark files in the same path order as local runs.
    digest = hashlib.sha256()
    with tarfile.open(archive) as bundle:
        bundle.getmember("src/main.cpp")
        for item in sorted(bundle.getmembers(), key=lambda entry: Path(entry.name)):
            if item.isfile():
                digest.update(item.name.encode() + b"\0" + bundle.extractfile(item).read())
    print("Fetched main at", revision, flush=True)
    return revision, digest.hexdigest()


def parallel(workers, function, items):
    with ThreadPoolExecutor(max_workers=workers) as pool:
        return list(pool.map(function, items))


class Fleet:
    """No machine is adopted by name. Only this run's labeled instances are deleted."""

    failure = False

    def __init__(self, root, *, project, image_project=None,
                 image_family="tsm-sc-family", user="tejas", network="default",
                 machine="e2-standard-2", client_machine="e2-standard-8", boot_disk=20,
                 prefix="tsm-shabdiz", iap=False, workers=48, jobs=2, install_deps=True, repo_dir=None):
        require(shutil.which("gcloud"), "Install and authenticate gcloud on the controller")
        require(all(re.fullmatch("[a-zA-Z][a-zA-Z0-9_.-]*", x)
                    for x in [project, user, network, machine, client_machine, image_family, image_project or project])
                and re.fullmatch("[a-z][a-z0-9-]{0,32}", prefix), "Invalid GCP settings")
        require(all(type(x) is int and x > 0 for x in [jobs, boot_disk, workers]), "Invalid fleet size")
        self.root = root
        self.project, self.user, self.network = project, user, network
        self.image_project, self.family = image_project or project, image_family
        self.machine, self.client_machine, self.disk = machine, client_machine, boot_disk
        self.prefix, self.workers, self.jobs, self.install = prefix, workers, jobs, install_deps
        self.tunnel = ["--tunnel-through-iap"] if iap else []
        self.uid = secrets.token_hex(7)
        self.repo_dir = f"/home/{user}/shabdiz" if repo_dir is None else repo_dir
        require(isinstance(self.repo_dir, str) and
                re.fullmatch(r"(/[a-zA-Z0-9_][a-zA-Z0-9_.-]*)+", self.repo_dir),
                "Set repo_dir to an absolute VM checkout path, e.g. /home/tejas/shabdiz")
        self.runtime = self.repo_dir + "/build/gcp"
        self.bundle = root / "main.bundle"
        self.fleet = {}
        self.history = []

    def compute(self, *args, project=None, timeout=300, **kwargs):
        return subprocess.run(["gcloud", "compute", *args, "--project", project or self.project,
                               "--quiet"], timeout=timeout, text=True, check=True, **kwargs)

    def __enter__(self):
        self.revision = json.loads((self.root / "manifest.json").read_text())["revision"]
        require(re.fullmatch("[0-9a-f]{40}", self.revision) and self.bundle.is_file(),
                "Missing main revision or Git bundle")
        image = self.compute("images", "describe-from-family", self.family, "--format=json",
                             project=self.image_project, stdout=subprocess.PIPE)
        self.image = json.loads(image.stdout)["name"]
        self.record()
        print(f"GCP project {self.project} · image {self.image} · shabdiz-run={self.uid}", flush=True)
        return self

    def record(self):
        save(self.root/"fleet.json", dict(project=self.project, label=self.uid, network=self.network,
             image=self.image, image_project=self.image_project, disk_gb=self.disk,
             iap=bool(self.tunnel), user=self.user, repo_dir=self.repo_dir,
             revision=self.revision, history=self.history))

    def ssh(self, vm, command, **kwargs):
        return self.compute("ssh", self.user+"@"+vm["name"], "--zone", vm["zone"],
                            *self.tunnel, "--command", command, **kwargs)

    def upload(self, vm, path):
        dst = f"{self.user}@{vm['name']}:{self.runtime}/"
        self.compute("scp", str(path), dst, "--zone", vm["zone"], *self.tunnel)

    def describe(self, vm):
        response = self.compute("instances", "describe", vm["name"], "--zone", vm["zone"],
                                "--format=json", stdout=subprocess.PIPE)
        data = json.loads(response.stdout)
        require(data.get("labels", {}).get("shabdiz-run") == self.uid, "Instance ownership mismatch")
        return data

    def checkout_commands(self):
        # Build from the image's main checkout. Never reset or clean the user's worktree.
        prepare = f"""set -eu
cd {self.repo_dir}
test -e .git || {{ echo "Expected a Git checkout in $PWD" >&2; exit 1; }}
test ! -L build && test ! -L build/gcp || {{ echo "Refusing a symlinked build directory" >&2; exit 1; }}
umask 077
mkdir -p build/gcp
test -z "$(ls -A build/gcp)" || {{ echo "Expected an empty build/gcp" >&2; exit 1; }}
chmod 700 build/gcp"""
        # A boot-time package job can own either the lists lock or a dpkg lock.
        # Retry only contention, with one shared wait budget per VM.
        packages = r"""apt_waits=60
apt_with_lock_retry() {
    while true; do
        if output=$(sudo -n env LC_ALL=C DEBIAN_FRONTEND=noninteractive apt-get "$@" 2>&1); then
            printf '%s\n' "$output"
            return 0
        else
            status=$?
        fi
        printf '%s\n' "$output" >&2
        case "$output" in
            *"Could not get lock "*"held by process"*|*"Could not get lock "*"Resource temporarily unavailable"*) ;;
            *) return "$status" ;;
        esac
        if [ "$apt_waits" -eq 0 ]; then
            echo "Package lock still busy after 300 seconds of waiting" >&2
            return "$status"
        fi
        apt_waits=$((apt_waits - 1))
        echo "Package lock busy. Retrying apt-get $1 in 5 seconds." >&2
        sleep 5
    done
}
apt_with_lock_retry update
apt_with_lock_retry install -y git g++ make libasio-dev libssl-dev python3""" if self.install else ""
        build = f"""set -eu
cd {self.repo_dir}
{packages}
test "$(git branch --show-current)" = main || {{ echo "Expected main in $PWD" >&2; exit 1; }}
changes=$(git status --porcelain --untracked-files=all --ignored -- src Makefile scripts/remote.py)
test -z "$changes" || {{ echo "Local benchmark changes in $PWD: $changes" >&2; exit 1; }}
git fetch --no-tags ./build/gcp/main.bundle refs/heads/main
test "$(git rev-parse FETCH_HEAD)" = {self.revision}
git merge --ff-only --no-overwrite-ignore FETCH_HEAD
test "$(git rev-parse HEAD)" = {self.revision} || {{ echo "VM main is ahead of this run" >&2; exit 1; }}
rm build/gcp/main.bundle
make -B -j{self.jobs}{' build/bench_failure' if self.failure else ''}"""
        return prepare, build

    def provision(self, vm):
        name, zone = vm["name"], vm["zone"]
        vm["state"] = "creating"
        try:
            self.compute("instances", "create", name, "--zone", zone, "--machine-type", vm["machine"],
                         "--network", self.network, "--image", self.image, "--image-project", self.image_project,
                         "--boot-disk-size", f"{self.disk}GB", "--boot-disk-type", "pd-balanced",
                         "--no-service-account", "--no-scopes", "--labels", "shabdiz-run="+self.uid, "--format=json",
                         stdout=subprocess.PIPE, timeout=600)
        except subprocess.CalledProcessError:
            vm["state"] = "create_failed"
            raise
        vm["state"] = "created"
        info = self.describe(vm)
        vm["ip"] = info["networkInterfaces"][0]["networkIP"]
        require(info["machineType"].split("/")[-1] == vm["machine"], "Machine type mismatch")
        deadline = time.monotonic()+240
        with (self.root/(name+".build.log")).open("w") as log:
            while True:
                try:
                    self.ssh(vm, 'test "$(timedatectl show -p NTPSynchronized --value)" = yes',
                             timeout=45, stdout=log, stderr=log)
                    break
                except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
                    if time.monotonic() > deadline:
                        raise RuntimeError(f"{name} SSH or clock sync failed. See {log.name}")
                    time.sleep(5)
            prepare, build = self.checkout_commands()
            try:
                self.ssh(vm, prepare, stdout=log, stderr=log)
                self.upload(vm, self.bundle)
                self.ssh(vm, build, timeout=1200, stdout=log, stderr=log)
            except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
                raise RuntimeError(f"{name} failed to prepare {self.repo_dir}. See {log.name}") from exc
        vm["revision"] = self.revision
        vm["state"] = "built"

    def remove(self, vm):
        if vm["state"] in ("planned", "not_found", "deleted"):
            return
        self.describe(vm)  # A missing or changed ownership label prevents deletion.
        self.compute("instances", "delete", vm["name"], "--zone", vm["zone"])
        vm["state"] = "deleted"

    def retire(self, roles):
        def retire_one(role):
            try:
                self.remove(self.fleet[role])
                return None
            except Exception as exc:
                return f"{role} {exc}"
        failures = [err for err in parallel(self.workers, retire_one, roles) if err]
        self.record()
        if failures:
            raise RuntimeError(f"Check remaining VMs in {self.root/'fleet.json'}: {failures}")
        for role in roles:
            del self.fleet[role]

    def __exit__(self, *exc):
        # A rejected create may leave no VM. Check once before attempting cleanup.
        # Successful creates and ambiguous timeouts always get individual ownership checks.
        failed = [v for v in self.fleet.values() if v["state"] == "create_failed"]
        if failed:
            try:
                result = self.compute("instances", "list", "--format=json(name,zone)",
                                      stdout=subprocess.PIPE)
                existing = {(v["name"], v["zone"].split("/")[-1]) for v in json.loads(result.stdout)}
            except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError):
                print("Cannot list instances. Checking each VM individually.", flush=True)
            else:
                for vm in failed:
                    if (vm["name"], vm["zone"]) not in existing:
                        vm["state"] = "not_found"
        self.retire(list(self.fleet))

    def placement(self, t):
        self.failure = bool(t.get("crash_mode"))
        # Cycle physical slots in region order. Every smaller fleet is a prefix.
        slots = t["replica_zones"]
        if "placement_strategy" in t:
            order = t.get("placement_zones", (t["replica_zones"][0], t["remote"]))
            slots = [order[i % len(order)] for i in range(t["replicas"])]
        zones = {str(i): z for i, z in enumerate(slots, 1)}
        pool = t.get("client_pool_zones", t["client_zones"])
        clients = ["client"] + [f"load-{i}" for i in range(1, len(pool))]
        active = list(zones) + clients[:t["active_clients"]]
        zones.update(zip(clients, pool))
        if "client_pool_zones" in t:
            require(t["client_zones"] == pool[:t["active_clients"]], "Inconsistent client placement")
            if self.fleet:
                require(all(role in self.fleet and self.fleet[role]["zone"] == zone
                            for role, zone in zones.items()), "Size sweep would grow or move the fleet")
        surplus = [role for role, vm in self.fleet.items() if zones.get(role) != vm["zone"]]
        if surplus:
            print(f"Deleting {len(surplus)} surplus VMs before n={t['replicas']}", flush=True)
            self.retire(surplus)
        if len(self.fleet) == len(zones):
            return active
        new = []
        for role, zone in zones.items():
            if role in self.fleet:
                continue
            name = f"{self.prefix}-{self.uid}-{len(self.history)+1}"
            vm = dict(name=name, role=role, zone=zone, state="planned",
                      machine=self.machine if role.isdigit() else self.client_machine)
            self.history.append(vm)
            self.fleet[role] = vm
            new.append(vm)
        self.record()
        try:
            if new:
                print(f"Creating and building {len(new)} VMs. Logs in {self.root}", flush=True)
            parallel(self.workers, self.provision, new)
        finally:
            self.record()
        return active

    def trial_hosts(self, t, roles):
        """Assign logical IDs to provisioned slots without moving or renaming VMs."""
        hosts = {role: self.fleet[role] for role in roles}
        if "placement_strategy" in t:
            # Assign each region's IDs in order. Replica 1 always uses slot 1.
            order = t.get("placement_zones", (t["replica_zones"][0], t["remote"]))
            slots = {zone: iter(range(i, t["replicas"] + 1, len(order)))
                     for i, zone in enumerate(order, 1)}
            for role, zone in enumerate(t["replica_zones"], 1):
                slot = next(slots[zone], None)
                require(slot is not None, "Unbalanced replica assignment")
                vm = self.fleet[str(slot)]
                require(vm["zone"] == zone, "Replica assigned to the wrong zone")
                hosts[str(role)] = dict(vm, role=str(role), physical_slot=str(slot))
        return hosts

    def run_role(self, folder, role, command, timeout, vm=None):
        if vm is None:
            vm = self.fleet[role]
        path = folder / (role + ".log")
        try:
            with path.open("w") as log:
                if role == "client":
                    with (folder / "client.json").open("w") as out:
                        self.ssh(vm, command, timeout=timeout, stdout=out, stderr=log)
                else:
                    self.ssh(vm, command, timeout=timeout, stdout=log, stderr=log)
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
            # SSH redirects the actual benchmark error into the role log.
            details = [f"Remote role {role} failed in {folder}"]
            for source in dict.fromkeys([path, folder / "client.log"]):
                if source.is_file():
                    tail = source.read_text(errors="replace").strip().splitlines()[-2:]
                    details.extend(f"{source.name}  {line[-500:]}" for line in tail)
            raise RuntimeError("\n".join(details)) from exc

    def __call__(self, t, folder, roles=None):
        if roles is None:
            roles = self.placement(t)
        hosts = self.trial_hosts(t, roles)
        save(folder / "hosts.json", hosts)
        n, k = t["replicas"], t["active_clients"]
        conf = config(t, [hosts[str(i)]["ip"] for i in range(1,n+1)],
                      [hosts[f"load-{i}"]["ip"] for i in range(1,k)])
        path = folder/"run.conf"
        path.write_text(conf)
        with tempfile.TemporaryDirectory() as temp:
            keys = Path(temp)/"keys"
            generate(list(range(1,n+1)), keys, pbft=t["protocol"].startswith("pbft"), extra=k-1)
            def stage(role):
                identity = role if role.isdigit() else "0" if role=="client" else str(n+int(role[5:]))
                bundle = Path(temp)/(role+".tgz")
                with tarfile.open(bundle, "w:gz") as tar:
                    tar.add(path, "run.conf")
                    tar.add(keys/identity, "keys/"+identity)
                self.upload(hosts[role], bundle)
            parallel(self.workers, stage, roles)

        start = time.time_ns()//1_000_000 + t["lead"]*1000 if t["events"] else 0
        if start:
            path.write_text(conf+f"start_unix_ms {start}\n")
        targets = crash_args(t) if t.get("crash_mode") else {}
        kills = {str(i): sec for sec,i in t["events"]}
        limit = t["lead"] + t["duration"] + 390

        def launch(role):
            args = " ".join(["failure", *targets.get(role, [])]) if targets else ""
            cmd = (f"set -eu; cd {self.repo_dir}; umask 077; "
                   f"tar xzf build/gcp/{role}.tgz -C build/gcp; rm build/gcp/{role}.tgz; "
                   f"exec python3 scripts/remote.py {role} {start} {kills.get(role,0)} {limit} {args}")
            self.run_role(folder, role, cmd, limit + 60, vm=hosts[role])

        # Start the coordinator last, after all listeners have launched. This
        # avoids treating slow SSH connections as replica failures.
        print(f"Starting {n} replicas and {k} clients", flush=True)
        with ThreadPoolExecutor(max_workers=len(roles)) as pool:
            pending = {role:pool.submit(launch, role) for role in roles if role != "client"}
            jobs = list(pending.values())
            deadline = time.monotonic()+150
            while pending:
                for role, future in list(pending.items()):
                    if future.done():
                        future.result()
                        raise RuntimeError(f"{role} exited during startup")
                    log = folder/(role+".log")
                    if log.exists() and "[BOOT]" in log.read_text(errors="replace"):
                        del pending[role]
                if time.monotonic() > deadline:
                    raise TimeoutError("Role launch timed out")
                time.sleep(.1)
            launch("client")
            for job in jobs:
                job.result()
