"""Validate a completed trial against the plan and save directly plottable records."""
import csv
import json
import re
from pathlib import Path

from .studies import require


def save(path, data):
    path = Path(path)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2, allow_nan=False) + "\n")
    tmp.replace(path)


def table(path, rows):
    if rows:
        with path.open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=rows[0].keys())
            writer.writeheader()
            writer.writerows(rows)


def entries(text, tag):
    for line in re.findall(r"\[" + tag + r"\] ([^\n]+)", text):
        yield {k: int(v) if v.isdigit() else v for k, v in re.findall(r"(\w+)=([^\s]+)", line)}


def verify_proposals(r, t):
    # Earlier version 9 runs used two active groups and did not count empty proposals.
    if "input_window_batches" not in t:
        require("input_window_batches" not in r, "Missing input window in plan")
        r["input_window_batches"] = 2
        return
    require(r.get("input_window_batches") == t["input_window_batches"], "Input window differs from plan")
    total, real, empty = (r[k] for k in ("proposals", "real_proposals", "empty_proposals"))
    require(all(type(v) is int and v >= 0 for v in (total, real, empty)) and real + empty == total,
            "Inconsistent proposal counts")
    for key, count in (("empty_proposal_pct", empty), ("pipeline_utilization_pct", real)):
        value = r[key]
        if total:
            require(type(value) in (int, float) and abs(value - 100 * count / total) < 1e-6,
                    f"Inconsistent {key}")
        else:
            require(value is None, f"Expected null {key} with no proposals")


def verify_placement(folder, t, r):
    require(t["replica_delay_us"] == r["delayed_frames"] == r["mean_injected_us"] == 0,
            "Expected real network paths without delay injection")
    hosts = json.loads((folder / "hosts.json").read_text())
    expected = {str(i): z for i, z in enumerate(t["replica_zones"], 1)}
    for i, zone in enumerate(t["client_zones"]):
        expected["client" if i == 0 else f"load-{i}"] = zone
    require({role: vm["zone"] for role, vm in hosts.items()} == expected and
            len({vm["name"] for vm in hosts.values()}) == len(expected),
            "Active replica or client hosts differ from the planned placement")


CATEGORIES = ("proposal", "voting", "recovery", "control")
COUNTERS = ("total_bytes", "total_messages", *(k + "_bytes" for k in CATEGORIES))


def verify_communication(folder, t, result):
    """Use one validated full-run execution count, independent of the ACK window."""
    committed = result["executed_ops"]
    require(not t["events"] and not t["read_percent"] and committed > 0,
            "Communication requires a complete write-only run with all replicas")
    rows = []
    for replica in range(1, t["replicas"] + 1):
        log = (folder / f"{replica}.log").read_text(errors="replace")
        reports = list(entries(log, "COMMUNICATION"))
        require(len(reports) == 1 and reports[0].get("replica") == replica,
                f"Expected one communication report from replica {replica}")
        row = reports[0]
        require(all(type(row.get(k)) is int and row[k] >= 0 for k in COUNTERS)
                and 0 < row["total_messages"] <= row["total_bytes"] // 5
                and row["total_bytes"] == sum(row[k + "_bytes"] for k in CATEGORIES),
                f"Invalid communication totals from replica {replica}")
        rows.append(row)
    result.update({k: sum(row[k] for row in rows) for k in COUNTERS})
    result["committed_transactions"] = committed
    result["messages_per_committed_txn"] = result["total_messages"] / committed
    # Normalize each trial before computing means over repetitions.
    for k in ("total", *CATEGORIES):
        name = "" if k == "total" else k + "_"
        result[name + "bytes_per_committed_txn"] = result[k + "_bytes"] / committed
    return rows


def verify_crashes(t, text, origin, window, r, records):
    events = list(entries(text, "CRASH"))
    observed = list(entries(text, "CLIENT_DISCONNECT"))
    targets = [node for sec, node in t["events"]]
    monotonic = (t.get("crash_clock") == "steady" or bool(observed) or
                 any("replica_elapsed_us" in e for e in events))
    if monotonic:
        # Client 0 records the first loss of each workload socket on one clock.
        observed.sort(key=lambda d: d["elapsed_us"])
        require([d["replica"] for d in observed] == targets,
                f"Missing, unexpected or out-of-order client disconnects {observed}")
        events.sort(key=lambda e: e["second"])
    else:
        # Preserve the original strict verifier for archived wall-clock-only logs.
        events.sort(key=lambda e: e["unix_ms"])
    require([(e["second"], e["replica"]) for e in events] == list(map(tuple, t["events"])),
            "Missing, unexpected or out-of-order crash")
    limits = [s for s, node in t["events"][1:]] + [t["end"] - 1]
    for i, (e, limit) in enumerate(zip(events, limits)):
        require(e["role"] == t["crash_mode"] and 1 <= e["leader"] <= t["replicas"] and
                (e["replica"] == e["leader"]) == (e["role"] == "leader") and
                e["slot"] > 0 and e["view"] >= 0, f"Wrong crash role or instance {e}")
        wall_ms = e["unix_ms"] - origin
        if monotonic:
            # Only the target's own timer tests eligibility. VM wall clocks can differ.
            elapsed = e.get("replica_elapsed_us")
            require(type(elapsed) is int, f"Missing replica timer for {e}")
            seen = observed[i]["elapsed_us"]
        else:
            elapsed = seen = wall_ms * 1000
        due = e["second"] * 1_000_000
        require(due <= elapsed < limit * 1_000_000,
                f"Crash outside [{e['second']}, {limit}) seconds, elapsed_us={elapsed}, event={e}")
        e.update(elapsed_s=elapsed / 1e6, delay_ms=(elapsed - due) / 1000,
                 observed_s=seen / 1e6, wall_elapsed_ms=wall_ms,
                 timing_source="steady" if monotonic else "legacy_wall")
    records["crashes"] = events
    # The workload socket can close after the target logged its exit.
    after = [s["acked_ops"] for s in window if s["second"] - 1 > events[-1]["observed_s"]]
    require(after and sum(after), "No full post-crash bucket with progress")
    r.update(crash_mode=t["crash_mode"], post_crash_seconds=len(after),
             post_crash_zero_seconds=after.count(0), post_crash_ops_sec=sum(after) / len(after))


def verify_collection(t, text, origin, r, records):
    """Check one common committed trigger and exactly N consecutive slow proposals."""
    rounds = t["collection_rounds"]
    markers = list(entries(text, "COLLECTION_TRIGGER"))
    events = sorted(entries(text, "COLLECTION"), key=lambda e: e["unix_ms"])
    if not rounds:
        require(not markers and not events, "Unexpected forced collection in control")
        r["observed_rounds"] = 0
        return
    require(len(markers) == 1, "Expected one client trigger. Rerun legacy collection trials.")
    elapsed = markers[0].get("elapsed_us")
    require(type(elapsed) is int and t["collect_after_seconds"] * 1_000_000 <= elapsed < t["duration"] * 1_000_000,
            "Collection trigger outside the configured client interval")
    replicas = list(range(1, t["replicas"] + 1))
    for e in events:
        require(e["replica"] in replicas and e["event"] in ("trigger", "armed", "collect", "proposal", "complete"),
                f"Unexpected collection event {e}")
        e["elapsed_s"] = (e["unix_ms"] - origin) / 1000

    def common_view(kind):
        rows = [e for e in events if e["event"] == kind]
        views = {e["view"] for e in rows}
        require(sorted(e["replica"] for e in rows) == replicas and len(views) == 1,
                f"Expected one common {kind} view across all replicas. Check duration and logs.")
        return views.pop()

    trigger = common_view("trigger")
    first = common_view("armed")
    last = first + rounds - 1
    require(trigger > 0 and first == trigger + 3 and common_view("complete") == last,
            "Incorrect collection start or incomplete execution")

    # View order is independent of clock skew across hosts.
    def by_view(kind):
        return sorted((e for e in events if e["event"] == kind), key=lambda e: e["view"])

    collects, proposals = by_view("collect"), by_view("proposal")
    require(len(collects) == len(proposals) == rounds and
            all(c["view"] == p["view"] == first + i and c["replica"] == p["replica"]
                for i, (c, p) in enumerate(zip(collects, proposals))),
            f"Expected exactly {rounds} matching collections and slow proposals in views {first}..{last}")
    r.update(observed_rounds=len(collects), collection_trigger_s=elapsed / 1e6,
             trigger_view=trigger, first_collect_view=first, last_collect_view=last,
             first_collect_s=collects[0]["elapsed_s"], last_slow_proposal_s=proposals[-1]["elapsed_s"],
             collection_complete_s=max(e["elapsed_s"] for e in events if e["event"] == "complete"))
    require(0 <= r["first_collect_s"] <= r["last_slow_proposal_s"] <= r["collection_complete_s"] < t["duration"],
            "Collection outside workload. Check duration and clock synchronization.")
    records["collection"] = events


def verify(folder, t):
    records = {}
    r = json.loads((folder / "client.json").read_text())
    verify_proposals(r, t)
    if t["study"] in ("size_four_regions", "outstanding_four_regions"):
        verify_placement(folder, t, r)
    if t["study"] == "delay" and t["platform"] == "gcp":
        if t["replica_delay_us"]:
            require(r["delayed_frames"] > 0 and r["mean_injected_us"] >= t["replica_delay_us"],
                    "Did not observe the requested replica delay")
        else:
            require(r["delayed_frames"] == 0 and r["mean_injected_us"] == 0,
                    "Unexpected delay in the zero-delay control")
    expected = {i for i in range(1, t["replicas"] + 1)} - {i for _, i in t["events"]}
    ids = ",".join(map(str, sorted(expected)))
    shared = ("protocol", "replicas", "in_flight", "active_clients", "client_threads",
              "replica_delay_us", "batch_size", "read_percent")
    fields = {k: t[k] for k in shared}
    shab, pbft = t["protocol"] == "shabdiz", t["protocol"].startswith("pbft")
    version = (12 if "client_delivery" in t else 11 if "batching" in t
               else 10 if "workload_seed" in t else 9)
    if version >= 12:
        require(t["client_delivery"] == r.get("client_delivery") == "broadcast_f_plus_one",
                "Expected broadcast delivery with f+1 confirmations")
        require(r.get("confirmations_required") == (t["replicas"] - 1) // 3 + 1 and
                r.get("max_async_per_client") == t["in_flight"] // t["active_clients"],
                "Unexpected confirmation threshold or client window")
    if version >= 11:
        require(t["batching"] == "leader_fifo" and 0 <= r["partial_ops"] < t["batch_size"],
                "Expected leader-selected batches and at most one incomplete tail")
        fields["batching"] = t["batching"]
    if version >= 10:
        require(t["workload_seed"] == t["repeat"], "Unexpected workload seed for repetition")
        fields.update(workload_seed=t["workload_seed"], zipfian_n=1000000, zipfian_alpha=0.99)
    fields.update(benchmark_version=version, verified_ids=ids, verified_replicas=len(expected),
                  pipeline=t["pipeline"] if shab else None, catch_up=t["catch_up"] if shab else None,
                  skip_failed_leaders=t["hints"], iths_rotate=t["iths_rotate"] if t["mode"]=="iths" else None,
                  warmup_seconds=t["start"], seconds=t["end"]-t["start"],
                  cooldown_seconds=t["duration"]-t["end"],
                  delta_ms=None if shab or pbft else t["delta_ms"],
                  pbft_timeout_ms=t["pbft_timeout_ms"] if pbft else None)
    fields["recovery"] = {"shabdiz":"wish", "iths":"synchronized_blog_views",
        "tetrabft":"suffix_view_change", "forget_it":"guarded_view_change"}.get(
            t["protocol"], "signed_view_change" if pbft else "reliable_notification")
    for k, v in fields.items():
        require(r[k] == v, f"{folder.name} expected {k}={v}, got {r[k]}")
    require(r["executed_ops"] + r["reads_acked_total"] + r["partial_ops"] == r["client_frames_per_replica"]
            and r["executed_batches"]*r["batch_size"] == r["executed_ops"], "Frame count mismatch")
    text = "\n".join(p.read_text(errors="replace") for p in sorted(folder.glob("*.log")))
    starts = list(entries(text, "CLIENT_START"))
    require(sorted(s["index"] for s in starts) == list(range(t["active_clients"])), "Missing client start")
    times = [s["unix_ms"] for s in starts]
    require(max(times)-min(times) == r["start_skew_ms"] <= 1000, "Client start skew")
    origin = r["client_start_ms"]
    require(origin == next(s["unix_ms"] for s in starts if s["index"]==0), "Inconsistent origin")
    logs = list(entries(text, "CLIENT_SEC"))
    samples = {(s["index"],s["sec"]): s for s in logs}
    require(len(samples) == len(logs) == t["duration"]*t["active_clients"], "Missing or duplicate ACK buckets")
    seconds = []
    for i in range(1, t["duration"] + 1):
        parts = [samples[j,i] for j in range(t["active_clients"])]
        count = sum(x["requests"] for x in parts)
        us = sum(x["latency_sum_us"] for x in parts)
        seconds.append(dict(second=i, acked_ops=count, latency_sum_us=us,
                            mean_latency_ms=us/(1000*count) if count else None,
                            measured=t["start"] < i <= t["end"]))
    window = seconds[t["start"]:t["end"]]
    ops = sum(s["acked_ops"] for s in window)
    avg = sum(s["latency_sum_us"] for s in window) / (1000*ops) if ops else 0
    require(ops > 0 and ops == r["acked_ops"] and abs(avg-r["mean_latency_ms"]) < .00006 and
            abs(ops/len(window)-r["throughput_ops_sec"]) < .00006, "Client measurement mismatch")
    records["seconds"] = seconds
    if t.get("crash_mode"):
        verify_crashes(t, text, origin, window, r, records)
    elif t["events"]:
        after = [s["acked_ops"] for s in window if s["second"] > max(e[0] for e in t["events"])+1]
        r.update(post_crash_seconds=len(after), post_crash_zero_seconds=after.count(0),
                 post_crash_ops_sec=sum(after)/len(after) if after else None)
        require(after and sum(after), "No full post-crash bucket with progress")
        if t["platform"] == "gcp" or "[CRASH]" in text:
            events = list(entries(text, "CRASH"))
            require(sorted((s["second"], s["replica"]) for s in events) ==
                    sorted(tuple(e) for e in t["events"]), "Missing crash event")
            for event in events:
                event["elapsed_s"] = (event["unix_ms"] - origin)/1000
                require(abs(event["elapsed_s"]-event["second"]) <= 1, "Mistimed crash")
            records["crashes"] = events

    if t["study"].startswith("collection_"):
        verify_collection(t, text, origin, r, records)
    if t["study"]=="memory":
        rows = []
        for s in entries(text, "MEMORY"):
            elapsed = (s["unix_ms"]-origin)/1000
            if 0 <= elapsed < t["duration"]:
                require(s["rss_kib"] > 0 and s["replica"]==t["measured_replica"] and
                        s["scenario"]==t["memory_scenario"], "Wrong memory sample")
                rows.append(dict(elapsed_s=elapsed, rss_mib=s["rss_kib"]/1024, **s))
        records["memory"] = rows
        require(len(rows)>=2 and rows[-1]["view"]>rows[0]["view"], "Insufficient memory samples")
        counter = {"drop_votes":"dropped_votes", "pause_pruning":"skipped_prunes"}.get(t["memory_scenario"])
        if counter:
            require(rows[-1][counter] > 0, f"No {counter} observed. Check the view window")
        r.update(last_sampled_view=rows[-1]["view"], dropped_votes=rows[-1]["dropped_votes"],
                 skipped_prunes=rows[-1]["skipped_prunes"])
    if t["study"] == "communication":
        records["communication"] = verify_communication(folder, t, r)
    return r, records


def check(folder, t):
    r, records = verify(folder, t)
    for name, rows in records.items():
        table(folder / (name + ".csv"), rows)
    save(folder/"verified.json", r)
    return r
