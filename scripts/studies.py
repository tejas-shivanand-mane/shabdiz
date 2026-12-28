"""CLI defaults matching the independent notebook cells. No cloud calls on import."""

from itertools import product
import ipaddress
import re

BASELINES = ["shabdiz", "iths", "pbft_fixed", "pbft_rotating", "tetrabft",
             "simple_it", "simple_it_bracha", "forget_it"]
COMPARISON = ["shabdiz_off", "shabdiz", "forget_it", "iths", "tetrabft",
              "simple_it", "pbft_fixed", "pbft_rotating"]
# Each triple is (number of client processes, YCSB threads per process, slots per thread).
# The process pools all slots across its threads.
ONE = (1, 2, 100)
CENTRAL = "us-central1-c"
WEST = "us-west1-b"
SCENARIOS = ["never_pruned", "normal_pruning", "drop_votes", "pause_pruning"]

FOUR_REGIONS = dict(protocols=["shabdiz", "forget_it", "tetrabft"], sizes=[16],
                    regions=("us-central1", "us-west1", "us-east1", "us-east4"),
                    zone_suffixes=("c", "b", "b", "a"),
                    placements=["randomized"], placement_seed=42,
                    duration=160, start=90, end=150, repeats=1)

# The GCP studies in RunGCP.ipynb use these defaults.
GCP = {
    "client_vms": dict(protocols=["shabdiz", "forget_it", "tetrabft", "simple_it"], sizes=[16],
                       client_vms=[4, 8], threads_per_client=2, outstanding=[800]),
    "outstanding": dict(protocols=["shabdiz", "forget_it", "tetrabft", "simple_it"], sizes=[16],
                        client_vms=4, threads_per_client=2, outstanding=[200, 400, 600, 800, 1000, 1200]),
    "size": dict(protocols=["forget_it", "shabdiz"], sizes=[49, 31, 16, 7, 4],
                 protocol_loads={"iths": (1, 1, 100), "tetrabft": (2, 2, 150)}),
    "outstanding_four_regions": dict(**FOUR_REGIONS, client_vms=4, threads_per_client=2,
                                     outstanding=[400, 600, 800]),
    "size_four_regions": dict(**FOUR_REGIONS, loads=[(4, 2, 75)], protocol_loads={}),
    "failure": dict(crash_modes=["non_leader", "leader"], start=0, crashes=[(100, 5), (120, 6), (140, 7)]),
    "communication": dict(protocols=BASELINES + ["shabdiz_off"], sizes=[10], start=110, end=150,
                  loads=[(1, 2, 150)], zone="us-central1-a"),
    "collection_rounds": dict(rounds=[0, 5, 50, 100, 300], after=90, duration=180),
    "collection_latency": dict(rounds=[5], after=100, zone=WEST, remotes=[
        "europe-west3-c", "northamerica-northeast2-b", "asia-northeast1-b",
        "asia-south1-c", WEST]),
    "collection_size": dict(rounds=[50], after=90, sizes=[24, 16, 8, 4], duration=180),
    "memory": dict(scenarios=SCENARIOS, sizes=[4], zone="us-central1-a", measured=2,
                   loads=[(1, 2, 150)], duration=360, window=(30000, 10000, 3000)),
    "delay": dict(protocols=["shabdiz", "tetrabft"], sizes=[16], loads=[(2, 2, 150)],
                  delays=[0, 5, 10, 15], duration=160, start=90, end=150, repeats=4, protocol_loads={}),
}

# Keep earlier studies available to existing CLI callers.
EXTRA_GCP = {
    "reads": dict(protocols=BASELINES, ratios=[10, 40], start=110, end=150,
                  loads=[(1, 2, 150)], zone="us-central1-a"),
    "load": dict(protocols=["shabdiz"], loads=[(1, 1, 100), (1, 2, 75), ONE,
                                              (2, 2, 75), (2, 2, 100), (2, 2, 125)]),
    "size_two_regions": dict(protocols=["shabdiz", "tetrabft"], sizes=[16], loads=[(2, 2, 150)],
                             regions=("us-central1", "us-west1"), zone_suffixes=("c", "b"),
                             placements=["alternating", "contiguous"], placement_seed=42,
                             duration=160, start=90, end=150, repeats=4, protocol_loads={}),
}

# The first five RunLocal cells use four replicas. Section 6 combines two delay plans below.
LOCAL = {
    "throughput": dict(protocols=BASELINES, loads=[(1, 2, 200)], start=2, duration=23),
    "failure": dict(crash_modes=["non_leader", "leader"], protocols=BASELINES, loads=[(1, 2, 200)], start=2, duration=23,
                    crashes=[(12, 1)]),
    "collection_rounds": dict(after=5, rounds=[0, 5, 50, 100, 300], duration=15,
                              loads=[(1, 2, 150)]),
    "memory": dict(scenarios=SCENARIOS, window=(100, 1000, 100), measured=2, duration=12),
    "pipeline": dict(protocols=["shabdiz_off", "shabdiz"], delays=[0, 5, 10],
                     loads=[(1, 2, 200)], start=2, duration=10, repeats=3),
}

# Retain the earlier sweeps for scripts that call plan() directly.
EXTRA_LOCAL = {
    "communication": dict(protocols=BASELINES + ["shabdiz_off"], sizes=[10], loads=[(1, 2, 150)],
                          start=2, duration=23),
    "load": dict(protocols=COMPARISON, loads=[ONE, (1, 2, 200)], start=1, duration=4, repeats=3),
    "delay": dict(protocols=COMPARISON, delays=[0, .5, 1, 5, 10, 25],
                  loads=[(1, 2, 200)], start=1, duration=4, repeats=3),
    "size": dict(protocols=["forget_it", "shabdiz", "iths"], sizes=[4, 7, 16], start=1),
    "reads": dict(protocols=BASELINES, ratios=[10, 40], start=1, loads=[(1, 2, 150)]),
    "collection_latency": dict(after=4, rounds=[5], delays=[0, 1, 5], duration=12),
    "collection_size": dict(after=4, rounds=[5], sizes=[4, 8, 16, 24], duration=12),
}


def settings(study, platform):
    from copy import deepcopy
    cloud = platform == "gcp"
    if platform not in ("local", "gcp"):
        raise ValueError("Choose local or gcp")
    slow = study.startswith("collection_") or study == "memory"
    defaults = dict(sizes=[10 if cloud else 4], protocols=["shabdiz"], loads=[ONE],
                    duration=210 if cloud else 6, repeats=1, batch=100, input_window_batches=14, delta_ms=1000,
                    iths_delta_ms=1000, iths_rotate=False, pbft_timeout_ms=2000,
                    catch_up=True, hints=True, start=150 if cloud and not slow else 0,
                    lead=45 if cloud and not slow else 0, zone=CENTRAL if cloud else "local")
    studies = {**EXTRA_GCP, **GCP} if cloud else {**EXTRA_LOCAL, **LOCAL}
    defaults.update(deepcopy(studies[study]))
    if "client_vms" in defaults:
        del defaults["loads"]
    if "regions" in defaults:
        del defaults["zone"]
    return defaults


def require(condition, message):
    if not condition:
        raise ValueError(message)


def split_zones(cfg, count):
    regions, suffixes = cfg["regions"], cfg["zone_suffixes"]
    require(isinstance(regions, (list, tuple)) and len(regions) == count,
            f"Choose exactly {count} GCP regions")
    require(isinstance(suffixes, (list, tuple)) and len(suffixes) == count and
            all(isinstance(s, str) and re.fullmatch(r"[a-z]", s) for s in suffixes),
            "Choose one zone letter per region in the same order")
    require("replica_zones" not in cfg, "Use regions and zone_suffixes for this study")
    zones = []
    for region, letter in zip(regions, suffixes):
        match = isinstance(region, str) and re.fullmatch(r"([a-z]+-[a-z]+[0-9]+)(?:-([a-z]))?", region)
        require(match, "Enter a region such as us-central1 or a full zone such as us-central1-c")
        zones.append(f"{match[1]}-{match[2] or letter}")
    require(len({zone.rsplit("-", 1)[0] for zone in zones}) == count, "Choose distinct GCP regions")
    layouts = cfg["placements"]
    require(isinstance(layouts, (list, tuple)) and layouts and
            all(p in ("alternating", "contiguous", "randomized") for p in layouts) and
            len(set(layouts)) == len(layouts), "Choose distinct alternating, contiguous or randomized placements")
    require(type(cfg["placement_seed"]) is int and 0 <= cfg["placement_seed"] < 2**64,
            "Use a nonnegative 64-bit placement_seed")
    return zones


def replica_layout(zones, n, strategy, seed):
    # Each region gets the same count for every strategy. Earlier zones get the remainder.
    if strategy == "alternating":
        return [zones[i % len(zones)] for i in range(n)]
    base, extra = divmod(n, len(zones))
    ids = [zone for i, zone in enumerate(zones) for _ in range(base + int(i < extra))]
    if strategy == "randomized":
        import random
        # Keep replica 1 on the first VM while shuffling the remaining IDs.
        rest = ids[1:]
        random.Random(f"{seed}:{n}").shuffle(rest)
        ids[1:] = rest
    return ids


def validate_delays(cfg):
    delays = cfg["delays"]
    require(isinstance(delays, (list, tuple)) and delays and
            all(type(d) in (int, float) and 0 <= d <= 1000 and (d == 0 or round(d * 1000) > 0)
                for d in delays), "Use delays from 0 to 1000 ms, with microsecond resolution")
    require(len({round(d * 1000) for d in delays}) == len(delays), "Duplicate delay in microseconds")
    for key in ("replica_zones", "client_zones"):
        require(all(z == cfg["zone"] for z in cfg.get(key, [])), "Use one zone for the delay study")


def calibration_loads(cfg, vary_clients):
    """Convert exact aggregate concurrency to the existing per-thread load format."""
    counts = cfg["client_vms"] if vary_clients else [cfg["client_vms"]]
    totals, threads = cfg["outstanding"], cfg["threads_per_client"]
    for values, name in ((counts, "client_vms"), (totals, "outstanding")):
        require(isinstance(values, (tuple, list)) and values and
                all(type(x) is int and x > 0 for x in values) and len(set(values)) == len(values),
                f"Use distinct positive integers for {name}")
    require(type(threads) is int and threads > 0, "Use a positive integer for threads_per_client")
    loads = []
    for clients in sorted(counts, reverse=True):
        workers = clients * threads
        for total in totals:
            require(total % workers == 0,
                    f"{total} outstanding must divide evenly among {clients} VMs × {threads} threads")
            loads.append((clients, threads, total // workers))
    return loads


def role_trials(trials, cfg):
    roles = cfg["crash_modes"]
    require(isinstance(roles, (list, tuple)) and roles and
            all(r in ("non_leader", "leader") for r in roles) and len(set(roles)) == len(roles),
            "Choose one or both distinct crash_modes from non_leader and leader")
    events = cfg["crashes"]
    seconds = [s for s, node in events]
    require(seconds and seconds == sorted(set(seconds)), "Use strictly increasing crash times")
    targets = [node for s, node in events]
    runs = []
    for t in trials:
        fixed = t["mode"] == "pbft_fixed" or (t["mode"] == "iths" and not t["iths_rotate"])
        # Avoid relying on unrelated timeouts to change a fixed primary.
        for role in roles if t["repeat"] % 2 else reversed(roles):
            if fixed and ((role == "non_leader" and 1 in targets) or
                          (role == "leader" and targets != list(range(1, len(targets) + 1)))):
                if t["repeat"] == 1:
                    print(f"Skipping {t['mode']} {role} for {targets}. "
                          "Fixed primaries start at 1 and advance on failure.")
                continue
            runs.append(dict(t, trial=len(runs) + 1, crash_mode=role, crash_clock="steady"))
    require(runs, "No eligible crash targets for the selected protocols and roles")
    return runs


def crash_args(t):
    # One private schedule per target. A missed role must not reorder failures.
    deadlines = [s for s, node in t["events"][1:]] + [t["end"] - 1]
    return {str(node): [t["crash_mode"], str(second), str(limit)]
            for (second, node), limit in zip(t["events"], deadlines)}


def plan(study, platform, **overrides):
    """Expand settings into ordered trials, preserving actual VM and thread counts."""
    cfg = settings(study, platform)
    allowed = set(cfg) | {"end", "client_zones", "replica_zones", "protocol_loads", "crashes"}
    require(not (overrides.keys() - allowed), f"Unknown settings {overrides.keys() - allowed}")
    cfg.update(overrides)
    if "client_vms" in cfg:
        require(not cfg.get("protocol_loads"), "Use the same calibration loads for every protocol")
        cfg["loads"] = calibration_loads(cfg, study == "client_vms")
    window_batches = cfg.get("input_window_batches", 14)
    require(type(window_batches) is int and 1 <= window_batches <= 1000000,
            "Use 1..1000000 input_window_batches")
    start, duration = cfg["start"], cfg["duration"]
    end = cfg.get("end", duration)
    require(all(type(v) is int and v > 0 for v in (cfg["repeats"], cfg["batch"], duration)),
            "Invalid repetitions, batch or duration")
    require(type(start) is int and type(end) is int and 0 <= start < end <= duration <= 86400,
            "Use a nonempty measurement window within the workload")
    require(all(type(cfg[k]) is bool for k in ("hints", "catch_up", "iths_rotate")), "Expected boolean")
    require(all(type(cfg[k]) is int and 1 <= cfg[k] <= 600000
                for k in ("delta_ms", "iths_delta_ms", "pbft_timeout_ms")), "Invalid timeout")
    require(type(cfg["lead"]) is int and 0 <= cfg["lead"] <= 600, "Invalid start lead")
    for key in ["sizes", "protocols", "loads", "ratios", "delays", "rounds", "scenarios", "remotes"]:
        if key in cfg:
            require(cfg[key] and len(set(map(str, cfg[key]))) == len(cfg[key]), f"Check {key}")
    modes = cfg["protocols"]
    require(set(modes) <= set(BASELINES + ["shabdiz_off"]), "Unknown protocol")
    if study == "communication":
        require(not cfg.get("crashes"), "Communication requires reports from all replicas")
    if study == "pipeline":
        require(set(modes) <= {"shabdiz", "shabdiz_off"} and not cfg.get("protocol_loads"),
                "Compare pipeline on and off with the same loads")
    if study.startswith("collection_") or study == "memory":
        require(modes == ["shabdiz"], "This intervention is specific to Shabdiz")
    require(set(cfg.get("scenarios", [])) <= set(SCENARIOS), "Invalid memory scenario")
    require(all(type(n) is int and 4 <= n <= 256 for n in cfg["sizes"]), "Use 4..256 replicas")
    if platform == "gcp" and study == "delay":
        validate_delays(cfg)
    size_sweep = platform == "gcp" and study in ("size", "size_two_regions", "size_four_regions", "outstanding_four_regions", "delay")
    if size_sweep:
        cfg["sizes"] = sorted(cfg["sizes"], reverse=True)
    if platform == "gcp":
        supported = {"shabdiz"} if study.startswith("collection_") or study == "memory" else set(BASELINES + ["shabdiz_off"])
        require(isinstance(cfg.get("protocol_loads", {}), dict) and
                set(cfg.get("protocol_loads", {})) <= supported,
                "Unknown protocol in protocol_loads")
    if "regions" in cfg:
        placement_zones = split_zones(cfg, 2 if study == "size_two_regions" else 4)
        cfg["zone"] = placement_zones[0]
    require(all(type(p) is int and 0 <= p <= 100 for p in cfg.get("ratios", [])), "Invalid read ratio")
    require(all(type(n) is int and 0 <= n < 2**32 for n in cfg.get("rounds", [])), "Invalid rounds")
    require(type(cfg.get("after", 0)) is int and 0 <= cfg.get("after", 0) < duration, "Collection trigger is outside the run")
    a, b, length = cfg.get("window", (30000, 10000, 3000))
    require(0 < a <= 10**12 and 0 < length < b <= 10**12, "Invalid memory window")
    events = cfg.get("crashes", [])
    require(not events or not (study.startswith("collection") or study=="memory"), "Use a separate failure study")
    require(len({id for sec, id in events}) == len(events) and
            all(type(s) is int and 0 < s < duration for s, _ in events), "Invalid crash schedule")
    require(not events or platform == "local" or cfg["lead"] > 0, "GCP crashes require a scheduled start")
    require(not events or max(sec for sec, node in events)+1 < end, "Include a full post-crash second")
    require(len(cfg["loads"])==1 or not cfg.get("protocol_loads"),
            "Use protocol_loads={} for a sweep with several loads")
    if study != "client_vms":
        require(len({a*b*c for a,b,c in cfg["loads"]})==len(cfg["loads"]), "Use distinct total loads")
    trials = []
    for remote, n in product(cfg.get("remotes", [""]), cfg["sizes"]):
        require(len(events) <= (n - 1)//3 and all(type(i) is int and 1 <= i <= n for _, i in events),
                "Crash schedule exceeds membership or fault budget")
        require(1 <= cfg.get("measured", 2) <= n, "Invalid measurement replica")
        require("forget_it" not in modes or n % 3 == 1, "Forget-IT requires n=3f+1")
        zones = cfg.get("replica_zones", [cfg["zone"]] * n)[:n]
        if study == "size_two_regions":
            remote = placement_zones[1]
        elif remote:
            require(n % 2 == 0 and "replica_zones" not in cfg, "Use an even, half-and-half placement")
            zones = [cfg["zone"]] * (n//2) + [remote] * (n//2)
        require(len(zones) == n, "Provide a zone for each replica")
        for rep in range(1, cfg["repeats"] + 1):
            order = (rep - 1) % len(modes)
            delays = cfg.get("delays", [0])
            layouts = cfg.get("placements", [None])
            for load, ratio, rounds, scenario, delay, strategy, mode in product(
                    cfg["loads"], cfg.get("ratios", [0]), cfg.get("rounds", [0]),
                    cfg.get("scenarios", ["none"]), delays if rep % 2 else delays[::-1],
                    layouts if rep % 2 else layouts[::-1], modes[order:] + modes[:order]):
                if strategy:
                    zones = replica_layout(placement_zones, n, strategy, cfg["placement_seed"])
                clients, threads, window = cfg.get("protocol_loads", {}).get(mode, load)
                limit = clients * threads * window
                require(all(type(x) is int and x > 0 for x in (clients, threads, window)) and
                        cfg["batch"] <= limit <= 1000000 and clients*threads <= 256, "Check load and batch size")
                require(0 <= delay <= 1000, "Invalid delay")
                client_zones = cfg.get("client_zones", [cfg["zone"]] * clients)[:clients]
                require(len(client_zones) == clients and all(re.fullmatch(r"[a-z][a-z0-9-]*", z)
                        for z in [*zones, *client_zones]), "Invalid VM placement")
                trials.append(dict(study=study, platform=platform, trial=len(trials)+1, repeat=rep,
                    mode=mode, protocol="shabdiz" if mode == "shabdiz_off" else mode,
                    pipeline=mode != "shabdiz_off", catch_up=cfg["catch_up"], hints=cfg["hints"],
                    iths_rotate=cfg["iths_rotate"], replicas=n, batch_size=cfg["batch"],
                    input_window_batches=window_batches, workload_seed=rep, batching="leader_fifo",
                    client_delivery="broadcast_f_plus_one",
                    active_clients=clients, threads_per_client=threads, in_flight=limit,
                    client_threads=clients*threads, read_percent=ratio, replica_delay_us=round(delay*1000),
                    duration=duration, start=start, end=end, lead=max(cfg["lead"], int(clients>1)),
                    delta_ms=cfg["iths_delta_ms"] if mode == "iths" else cfg["delta_ms"],
                    pbft_timeout_ms=cfg["pbft_timeout_ms"], events=events, replica_zones=zones,
                    client_zones=client_zones, remote=remote, collection_rounds=rounds,
                    collect_after_seconds=cfg.get("after", 0), memory_scenario=scenario,
                    measured_replica=cfg.get("measured", 2), window_start=a,
                    window_period=b, window_length=length))
                if strategy:
                    if study in ("size_four_regions", "outstanding_four_regions"):
                        trials[-1]["placement_zones"] = placement_zones
                    seed = cfg["placement_seed"] if strategy == "randomized" else None
                    trials[-1].update(placement_strategy=strategy, placement_seed=seed,
                                      placement_id=strategy if seed is None else f"randomized_seed{seed}")
    if study == "client_vms":
        # Complete all repetitions and loads before deleting surplus client VMs.
        trials.sort(key=lambda t: (-t["active_clients"], -t["replicas"]))
        for i, t in enumerate(trials, 1):
            t["trial"] = i
    if size_sweep:
        # Reserve the largest selected client layout once. Only active clients send requests.
        pool = max((t["client_zones"] for t in trials), key=len)
        for t in trials:
            t["client_pool_zones"] = pool
    return role_trials(trials, cfg) if study == "failure" else trials


def config(t, replica_ips, extra_ips, peer_port=9100, client_port=12000, load_port=12100):
    require(len(replica_ips) == t["replicas"] and len(extra_ips) + 1 == t["active_clients"],
            "Incomplete host map")
    for addr in [*replica_ips, *extra_ips]:
        ipaddress.IPv4Address(addr)
    keys = ("protocol", "batch_size", "input_window_batches", "workload_seed", "in_flight", "client_threads",
            "read_percent", "delta_ms",
            "pbft_timeout_ms", "replica_delay_us", "collect_after_seconds", "collection_rounds",
            "memory_scenario", "measured_replica", "window_start", "window_period", "window_length")
    lines = [f"{k} {t[k]}" for k in keys]
    if t["study"] == "communication":
        lines.append("communication_counters on")
    for key in ("pipeline", "catch_up", "iths_rotate", "hints"):
        name = "skip_failed_leaders" if key == "hints" else key
        lines.append(f"{name} {'on' if t[key] else 'off'}")
    lines.extend([f"client_lead_seconds {t['lead']}", f"warmup_seconds {t['start']}",
                  f"seconds {t['end'] - t['start']}", f"cooldown_seconds {t['duration'] - t['end']}"])
    lines.extend(f"replica {i} {addr} {peer_port} {client_port}" for i, addr in enumerate(replica_ips, 1))
    lines.extend(f"extra_client {addr} {load_port}" for addr in extra_ips)
    return "\n".join(lines) + "\n"
