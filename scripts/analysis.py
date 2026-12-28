"""Recompute results from raw ACK records. Separate incompatible configurations."""
import json
from pathlib import Path

import pandas as pd
import matplotlib.pyplot as plt

from .experiments import ROOT
from .records import verify, save, CATEGORIES, COUNTERS
from .results import comparison_key, has_results, result_groups
from .studies import require

NAMES = {"shabdiz": "Shabdiz", "shabdiz_off": "Shabdiz (pipeline off)", "iths": "IT-HS (Part One)",
         "forget_it": "Forget-IT", "simple_it": "Simple-IT", "simple_it_bracha": "Simple-IT (Bracha)",
         "pbft_fixed": "PBFT (fixed)", "pbft_rotating": "PBFT (rotating)", "tetrabft": "TetraBFT"}
METRICS = {"throughput_ops_sec":"Throughput (ops/s)", "mean_latency_ms":"Mean completion latency (ms)"}
AXES = {"client_vms": ("active_clients", "Client VMs"), "outstanding": ("in_flight", "Outstanding requests"),
        "load":("in_flight","Outstanding requests"), "size":("replicas","Replicas"),
        "size_two_regions":("replicas","Replicas"),
        "outstanding_four_regions": ("in_flight", "Outstanding requests"),
        "size_four_regions":("replicas","Replicas"),
        "pipeline":("delay_ms","One-way replica delay (ms)"),
        "delay":("delay_ms","One-way replica delay (ms)"), "reads":("read_percent","Reads (%)")}
FACTORS = ["replicas", "input_window_batches", "active_clients", "threads_per_client", "in_flight", "delay_ms", "read_percent",
           "collection_rounds", "remote", "memory_scenario"]


def latest(study, platform, results=None):
    root = Path(results or ROOT/"results").expanduser().resolve()/platform/study
    return root if has_results(root) else None


def read(path):
    return json.loads(path.read_text())


def size_fields(t):
    zones = t["replica_zones"]
    order = t.get("placement_zones", list(dict.fromkeys(zones)))
    counts = [f"{zones.count(z)} in {z}" for z in order]
    # Baselines report null for Shabdiz-only options. Pair on the shared plan.
    fields = dict(planned_catch_up=t["catch_up"],
                placement=" + ".join(counts), replica_layout=",".join(zones),
                client_placement=",".join(t["client_zones"]),
                per_thread=t["in_flight"] // t["client_threads"])
    if "placement_zones" in t:
        fields["zone_order"] = ",".join(order)
    return fields


def label(t, study, timeline):
    parts = [NAMES[t["mode"]]]
    if t.get("crash_mode"):
        parts.append(t["crash_mode"])
    if timeline or study not in ("size", "size_two_regions", "size_four_regions"):
        parts.append(f"n={t['replicas']}")
    if "per_thread" in t and study != "outstanding_four_regions":
        parts.append(f"{t['in_flight']} outstanding "
                     f"({t['active_clients']}×{t['threads_per_client']}×{t['per_thread']})")
    elif study == "client_vms":
        parts.append(f"{t['in_flight']} outstanding · {t['threads_per_client']} threads/VM")
        if timeline:
            parts.append(f"{t['active_clients']} client VMs")
    elif study in ("outstanding", "outstanding_four_regions"):
        parts.append(f"VMs={t['active_clients']} · threads/VM={t['threads_per_client']}")
        if timeline:
            parts.append(f"{t['in_flight']} outstanding")
    elif timeline or study != "load":
        parts.append(f"{t['in_flight']} outstanding")
    if timeline:
        if study in ("size_two_regions", "size_four_regions", "outstanding_four_regions"):
            parts.append(t["placement_id"])
        if study in ("delay", "pipeline") or (study=="collection_latency" and not t["remote"]):
            parts.append(f"{t['delay_ms']:g} ms")
        if study=="reads":
            parts.append(f"{t['read_percent']}% reads")
        if study.startswith("collection"):
            parts.append(f"{t.get('observed_rounds', 0)}/{t['collection_rounds']} collections")
        if t["remote"] and study not in ("size_two_regions", "size_four_regions"):
            parts.append(t["remote"])
        if study=="memory":
            parts.append(t["memory_scenario"].replace("_"," "))
    return " · ".join(parts)


def factors(trials):
    return FACTORS + [k for k in ("placement_id", "zone_order", "crash_mode") if k in trials]


def collect(root, manifest, window):
    """Fail closed on missing trials, missing survivors or inconsistent completion counts."""
    rows, times, memory, events = [], [], [], []
    problems = []
    for index,t in enumerate(manifest["trials"], 1):
        folder = (manifest["folders"][index - 1] if "folders" in manifest
                  else root / f"trial-{index:04d}")
        try:
            require(("folders" in manifest or t["trial"] == index) and t["platform"]==manifest["platform"] and
                    t["study"]==manifest["study"] and read(folder/"plan.json")==t, "Plan differs")
            require(not (folder/"failed.json").exists() and (folder/"verified.json").exists(),
                    "Trial was interrupted or failed")
            r, records = verify(folder, t)
            d = pd.DataFrame(records["seconds"])
            left,right = (t["start"],t["end"]) if window is None else window
            require(type(left) is type(right) is int and 0 <= left < right <= t["duration"], "Check window")
            d["measured"] = (d.second>left)&(d.second<=right)
            a = d[d.measured]
            total = int(a.acked_ops.sum())
            require(total>0,"Empty measurement window")
            row = {**t, **r}
            if t["platform"] == "gcp" and t["study"] in ("size", "size_two_regions", "size_four_regions", "outstanding_four_regions", "delay"):
                row.update(size_fields(t))
                if t["study"] == "size_two_regions":
                    row.setdefault("placement_id", "legacy_alternating")
                if t["study"] == "delay":
                    row["observed_delay_ms"] = r["mean_injected_us"] / 1000
            row.update(trial=index, original_trial=t["trial"], result_folder=str(folder.relative_to(root)),
                       created_utc=manifest["run_dates"][index - 1] if "run_dates" in manifest else manifest.get("created_utc"))
            row.update(analysis_start=left, analysis_end=right, delay_ms=t["replica_delay_us"]/1000,
                       acked_ops=total, throughput_ops_sec=total/(right-left),
                       mean_latency_ms=a.latency_sum_us.sum()/(1000*total),
                       zero_seconds=int((a.acked_ops==0).sum()), revision=manifest["revision"],
                       source_sha256=manifest["source_sha256"])
            if t.get("crash_mode"):
                observed = [e["observed_s"] for e in records["crashes"]]
                first = min(records["crashes"][0]["elapsed_s"], observed[0])
                before = a[a.second <= first]
                after = a[a.second - 1 > observed[-1]]
                pre, post = before.acked_ops.mean(), after.acked_ops.mean()
                row.update(crash_times_s=observed, pre_crash_seconds=len(before), pre_crash_ops_sec=pre,
                           post_crash_seconds=len(after), post_crash_ops_sec=post,
                           post_crash_zero_seconds=int((after.acked_ops == 0).sum()),
                           throughput_change_pct=100 * (post / pre - 1) if pre > 0 else None)
            elif t["events"]:
                after = a[a.second > max(sec for sec,node in t["events"])+1]
                row.update(post_crash_seconds=len(after),post_crash_zero_seconds=int((after.acked_ops==0).sum()),
                           post_crash_ops_sec=after.acked_ops.mean())
            if t["protocol"]!="shabdiz" or not r["proposals"]:
                row["early_proposal_pct"] = None
            row["series"] = label(row, t["study"], False)
            row["trace"] = label(row, t["study"], True)
            tags = dict(trial=index, repeat=t["repeat"], trace=row["trace"], mode=t["mode"])
            if t.get("crash_mode"):
                tags["crash_mode"] = t["crash_mode"]
            times.append(d.assign(**tags))
            if t["study"]=="memory":
                mem = pd.DataFrame(records["memory"])
                memory.append(mem.assign(**tags))
                row["peak_rss_mib"] = mem.rss_mib.max()
                row["peak_retained_ballots"] = mem.retained_ballots.max()
            for kind in ("collection","crashes"):
                if kind in records:
                    events.append(pd.DataFrame(records[kind]).assign(kind=kind, **tags))
            rows.append(row)
        except Exception as exc:
            problems.append(f"{folder} {exc}")
    if problems:
        raise ValueError(f"Incomplete session {root}. No trials were silently dropped.\n"+"\n".join(problems))
    trials = pd.DataFrame(rows)
    # Keep numeric columns comparable even if one run has only nulls.
    for key in ("delta_ms", "pbft_timeout_ms", "pipeline_utilization_pct",
                "empty_proposal_pct", "early_proposal_pct"):
        if key in trials:
            trials[key] = pd.to_numeric(trials[key])
    for cols in ([*factors(trials),"mode","repeat"], ["trace","repeat"]):
        require(not trials.duplicated(cols).any(), "Ambiguous trial or plot labels. Separate load layouts.")
    return trials, pd.concat(times), (pd.concat(memory) if memory else None), (pd.concat(events) if events else None)


def paired(trials):
    """Pair on load layout, placement, delay, read mix and repetition."""
    keys = [*factors(trials),"repeat"]
    if "replica_layout" in trials:
        keys += ["replica_layout", "client_placement", "batch_size", "duration",
                 "analysis_start", "analysis_end", "lead", "hints", "planned_catch_up"]
    shab = trials[trials["mode"]=="shabdiz"]
    other = trials[trials["mode"]!="shabdiz"]
    data = shab.merge(other, on=keys, suffixes=("_shabdiz","_baseline"), validate="one_to_many")
    if data.empty:
        return data
    data["throughput_gain_pct"] = 100*(data.throughput_ops_sec_shabdiz/data.throughput_ops_sec_baseline-1)
    data["latency_reduction_pct"] = 100*(1-data.mean_latency_ms_shabdiz/data.mean_latency_ms_baseline)
    return data[[*keys,"trial_shabdiz","trial_baseline","mode_baseline","throughput_gain_pct",
                 "latency_reduction_pct"]]


def summarize(trials):
    # Proposal diagnostics cover the whole trial, including warmup and drain.
    metrics = [*METRICS, "observed_delay_ms", "proposals", "real_proposals", "empty_proposals",
               "empty_proposal_pct", "pipeline_utilization_pct", "early_proposal_pct","pre_crash_ops_sec","throughput_change_pct","post_crash_zero_seconds","post_crash_ops_sec","observed_rounds",
               "peak_rss_mib","peak_retained_ballots"]
    metrics += [*COUNTERS, "committed_transactions", "bytes_per_committed_txn", "messages_per_committed_txn",
                *(k + "_bytes_per_committed_txn" for k in CATEGORIES)]
    stats = {"repeats":("repeat","size")}
    for k in metrics:
        if k in trials and (k in ("pipeline_utilization_pct", "empty_proposal_pct") or trials[k].notna().any()):
            stats[k] = (k,"mean")
            stats[k+"_sd"] = (k,"std")
    groups = ["mode", "series", *factors(trials)]
    if "replica_layout" in trials:
        groups += ["per_thread", "placement", "replica_layout", "client_placement"]
    study = trials.study.iloc[0]
    if study in ("client_vms", "outstanding", "outstanding_four_regions"):
        stats["median_throughput_ops_sec"] = ("throughput_ops_sec", "median")
        stats["median_latency_ms"] = ("mean_latency_ms", "median")
    summary = trials.groupby(groups, sort=False, dropna=False).agg(**stats).reset_index()
    if study == "client_vms":
        # Adjacent client counts at a fixed total, within one build and deployment.
        summary = summary.sort_values(["mode", "replicas", "in_flight", "active_clients"], ignore_index=True)
        series = summary.groupby(["mode", "replicas", "threads_per_client", "in_flight"], sort=False)
        summary["previous_client_vms"] = series.active_clients.shift()
        previous = series.median_throughput_ops_sec.shift()
        summary["throughput_change_pct"] = 100 * (summary.median_throughput_ops_sec / previous.where(previous > 0) - 1)
    elif study in ("outstanding", "outstanding_four_regions"):
        # Compare loads only within a fixed client layout, build and deployment.
        summary = summary.sort_values(["mode", "replicas", "active_clients", "in_flight"], ignore_index=True)
        keys = ["mode", "replicas", "active_clients", "threads_per_client"]
        if study == "outstanding_four_regions":
            keys += ["placement_id", "zone_order", "replica_layout", "client_placement"]
        series = summary.groupby(keys, sort=False)
        peak = series.median_throughput_ops_sec.transform("max")
        summary["pct_of_peak"] = 100 * summary.median_throughput_ops_sec / peak
        eligible = (summary.pct_of_peak >= 95) & (series.in_flight.transform("size") > 1)
        first = summary[eligible].drop_duplicates(keys).index
        summary["load_candidate"] = summary.index.isin(first)
        summary["slots_per_thread"] = summary.in_flight // (summary.active_clients * summary.threads_per_client)
    return summary


def finish(fig, out, name, show, *, format_axes=True, dpi=180):
    for ax in fig.axes:
        if not format_axes:
            continue
        ax.grid(axis="y", color="0.88", linewidth=.65)
        ax.spines[["top","right"]].set_visible(False)
        if ax.get_legend_handles_labels()[0]:
            ax.legend(frameon=False, fontsize=8, loc="upper left", bbox_to_anchor=(1.01,1))
    for ext in ("png","pdf"):
        fig.savefig(out/(name+"."+ext), dpi=dpi, bbox_inches="tight")
    if show:
        from IPython.display import display
        display(fig)
    plt.close(fig)


def curve_segments(summary, x="in_flight"):
    """Use the study series and x-axis, independent of run metadata."""
    if "comparison_group" not in summary:
        return [(g, dict(label=name, marker="o")) for name, g in summary.groupby("series", sort=False)]

    segments = []
    for i, (_, points) in enumerate(summary.groupby("series", sort=False)):
        points = points.sort_values(x)
        style = dict(label=points.series.iloc[0], color=f"C{i % 10}", marker="o")
        # Keep every verified point. Never average or pick between different
        # layouts at the same x value just to draw a line.
        repeated = points[x].duplicated(keep=False)
        if not repeated.all():
            segments.append((points[~repeated], style))
        if repeated.any():
            values = sorted(set(points.loc[repeated, x]))
            print(style["label"], "has multiple measurements at", x, values, "shown as separate markers.")
            label = style["label"] if repeated.all() else "_nolegend_"
            segments.append((points[repeated], dict(style, linestyle="none", label=label)))
    return segments


def protocol_bars(summary, out, show, metrics, figsize):
    """Compare protocols directly when the study has one size and one row per mode."""
    first = summary.iloc[0]
    zones = first.zone_order.replace(",", " / ")
    layout = first.placement_id.replace("_seed", " · seed ")
    shared_load = summary[["in_flight", "active_clients", "threads_per_client"]].drop_duplicates().shape[0] == 1
    title = f"{first.replicas} replicas · {layout}"
    if shared_load:
        title += f" · {first.in_flight} outstanding ({first.active_clients}×{first.threads_per_client}×{first.per_thread})"
    for metric, ylabel in metrics.items():
        points = summary.dropna(subset=[metric])
        if points.empty:
            continue
        fig, ax = plt.subplots(figsize=figsize)
        ax.set_axisbelow(True)
        labels = []
        for i, (_, row) in enumerate(points.iterrows()):
            sd = row[metric + "_sd"]
            bar = ax.bar(i, row[metric], width=.64, color=f"C{i % 10}",
                         yerr=None if pd.isna(sd) else sd, capsize=4)
            value = f"{row[metric]:,.0f}" if metric == "throughput_ops_sec" else f"{row[metric]:,.2f}"
            ax.bar_label(bar, labels=[value], padding=4, fontsize=9)
            labels.append(NAMES[row["mode"]] if shared_load else row.series.replace(" · ", "\n"))
        ax.set(ylabel=ylabel, xticks=range(len(labels)), ylim=(0, None))
        ax.set_xticklabels(labels, fontsize=9, rotation=20 if len(labels) > 4 else 0)
        ax.set_ylim(0, ax.get_ylim()[1] * 1.15)
        ax.set_title(f"{title}\n{zones}", fontsize=10)
        finish(fig, out, metric, show)


def window_note(summary):
    """Identify exceptions to the most common replica window among visible points."""
    windows = summary.input_window_batches
    if windows.nunique() < 2:
        return ""
    common = windows.mode().iloc[0]
    others = summary[windows != common]
    details = []
    for (series, window), points in others.groupby(["series", "input_window_batches"], sort=False):
        mode = points["mode"].iloc[0]
        name = NAMES[mode] if summary.loc[summary["mode"] == mode, "series"].nunique() == 1 else series
        values = [f"{n:,}" for n in sorted(points.in_flight.unique())]
        loads = " and ".join(values) if len(values) == 2 else ", ".join(values)
        details.append(f"{name} used {window} batches at {loads} outstanding requests.")
    return "Input window · " + "\n".join(details) + f" All other points used {common}."


def curves(study, summary, out, show):
    if (study == "size_four_regions" and summary.replicas.nunique() == 1 and
            summary.zone_order.nunique() == 1 and summary["mode"].is_unique):
        return protocol_bars(summary, out, show, METRICS, (7, 3.6))
    x,xlabel = AXES[study]
    load_sweep = study in ("outstanding", "outstanding_four_regions")
    if load_sweep and "comparison_group" in summary:
        summary = summary.assign(series=[label(t, study, False) for t in summary.to_dict("records")])
    if "replica_layout" in summary:
        zones = (summary.zone_order.str.replace(",", " / ") if "zone_order" in summary else
                 summary.replica_layout.map(lambda z: " / ".join(dict.fromkeys(z.split(",")))))
        if zones.nunique() > 1 or summary.groupby("series").client_placement.nunique().gt(1).any():
            summary = summary.assign(series=summary.series + " · " + zones + " · clients " + summary.client_placement)
    note = window_note(summary) if load_sweep else ""
    segments = curve_segments(summary, x)
    for metric,ylabel in METRICS.items():
        fig,ax = plt.subplots(figsize=(7,3.6))
        for g, style in segments:
            g = g.sort_values(x)
            err = g[metric+"_sd"]
            ax.errorbar(g[x],g[metric],yerr=err if err.notna().any() else None,
                        markersize=4, linewidth=1.5, capsize=3, **style)
        ax.set(xlabel=xlabel, ylabel=ylabel, xticks=sorted(summary[x].unique()), ylim=(0,None))
        if study=="delay" and len(summary)>3:
            ax.set_xscale("symlog",linthresh=1)
            ax.set_xticks(sorted(summary[x].unique()), [f"{n:g}" for n in sorted(summary[x].unique())])
        if "replica_layout" in summary:
            if zones.nunique() == 1:
                ax.set_title(zones.iloc[0])
            if "placement_id" in summary:
                ax.set_title(f"{summary.placement_id.iloc[0]} · {ax.get_title()}".rstrip(" ·"))
        if note:
            ax.text(0, -0.24, note, transform=ax.transAxes, va="top", fontsize=8, color="0.3")
        finish(fig,out,metric,show)
    if study in ("load", "outstanding", "outstanding_four_regions"):
        fig,ax = plt.subplots(figsize=(7,3.6))
        for g, style in segments:
            g = g.sort_values(x)
            ax.plot(g.throughput_ops_sec,g.mean_latency_ms,markersize=4,**style)
            for r in g.itertuples():
                ax.annotate(str(r.in_flight),(r.throughput_ops_sec,r.mean_latency_ms),
                            textcoords="offset points",xytext=(3,5),fontsize=7)
        ax.set(xlabel="Throughput (ops/s)",ylabel="Mean completion latency (ms)")
        if study == "outstanding_four_regions":
            title = summary.placement_id.iloc[0]
            if zones.nunique() == 1:
                title += " · " + zones.iloc[0]
            ax.set_title(title, fontsize=10)
        if note:
            ax.text(0, -0.24, note, transform=ax.transAxes, va="top", fontsize=8, color="0.3")
        finish(fig,out,"throughput_vs_latency",show)


def timelines(study, trials, times, out, show, normalize):
    # Keep repetitions separate. Averages can hide outages and shift event times.
    groups = ["repeat"]
    if "crash_mode" in trials:
        groups.append("crash_mode")
    if study in ("load", "outstanding", "client_vms", "outstanding_four_regions"):
        groups.append("in_flight")
    elif study in ("size", "size_two_regions", "size_four_regions"):
        groups.append("replicas")
    elif study=="reads":
        groups.append("read_percent")
    elif study in ("delay", "pipeline"):
        groups.append("delay_ms")
    elif study in ("collection_rounds", "collection_size"):
        key = "collection_rounds" if study == "collection_rounds" else "replicas"
        trials = trials.sort_values(key, kind="stable")
    # A crash marker must describe every trace on its axes.
    schedules = trials.events.map(lambda events: tuple(sorted(map(tuple, events))))
    if schedules.nunique() > 1:
        trials = trials.assign(schedule=pd.factorize(schedules)[0] + 1)
        groups.append("schedule")
    for _, rows in trials.groupby(groups, sort=False):
        for field, ylabel in METRICS.items():
            fig,ax = plt.subplots(figsize=(7,3.3))
            for r in rows.itertuples():
                d = times[times.trial==r.trial]
                y = d.acked_ops if field=="throughput_ops_sec" else d.mean_latency_ms
                if normalize:
                    start,end = normalize
                    require(0<=start<end<=r.duration, "Invalid normalization window")
                    base = d[(d.second>start)&(d.second<=end)]
                    require(base.acked_ops.sum()>0, "No baseline ACKs")
                    scale = (base.acked_ops.mean() if field=="throughput_ops_sec"
                             else base.latency_sum_us.sum()/(1000*base.acked_ops.sum()))
                    require(scale>0, "Zero baseline")
                    y = y/scale
                line, = ax.plot(d.second,y,label=r.trace,linewidth=1.3,marker="." if len(d)<30 else None)
                if hasattr(r, "crash_times_s"):
                    for actual in r.crash_times_s:
                        ax.axvline(actual, lw=1, color=line.get_color(), alpha=.5)
                if r.collection_rounds:
                    ax.axvspan(r.first_collect_s, r.collection_complete_s, color=line.get_color(), alpha=0.12)
                    ax.axvline(r.first_collect_s, ls=":", lw=1, color=line.get_color())
                    ax.axvline(r.collection_complete_s, ls="--", lw=1, color=line.get_color())
            first = rows.iloc[0]
            for sec,node in first.events:
                ax.axvline(sec,ls="--",lw=1,color="0.35")
                ax.text(sec,1.01,f"R{node}",transform=ax.get_xaxis_transform(),fontsize=8)
            ax.set(xlabel="Elapsed client time (s)",ylabel="Ratio to baseline" if normalize else ylabel,
                   ylim=(0,None), xlim=(0,rows.duration.max() + .15))
            prefix = "normalized" if normalize else "timeline"
            suffix = "_".join(f"{k}-{first[k]}" for k in groups)
            finish(fig,out,f"{prefix}_{field}_{suffix}",show)


def memory_plots(memory, out, show):
    for rep, group in memory.groupby("repeat"):
        for x,xlabel in [("elapsed_s","Elapsed client time (s)"),("view","View")]:
            for y,ylabel in [("rss_mib","Resident memory (MiB)"),("retained_ballots","Retained ballots")]:
                fig,ax = plt.subplots(figsize=(7,3.5))
                for _, g in group.groupby("trial", sort=False):
                    name = g.trace.iloc[0]
                    ax.plot(g[x],g[y],label=name,linewidth=1.4)
                ax.set(xlabel=xlabel, ylabel=ylabel, ylim=(0,None))
                finish(fig,out,f"{y}_by_{x}_repeat-{rep}",show)


def communication_plots(summary, out, show):
    # Never stack byte counts across different trials, builds or client layouts.
    keys = ["replicas", "in_flight", "active_clients", "threads_per_client", "input_window_batches"]
    if "comparison_group" in summary:
        keys.append("comparison_group")
    panels = list(summary.groupby(keys, sort=False, dropna=False))
    for i, (layout, rows) in enumerate(panels, 1):
        suffix = "" if len(panels) == 1 else f"_{i}"
        labels = [NAMES[m] for m in rows["mode"]]
        colors = ["#2878B5", "#EA9134", "#B54D61", "#369986"]
        for name, xlabel in [("bytes_per_committed_txn", "Bytes per committed transaction"),
                             ("messages_per_committed_txn", "Messages per committed transaction")]:
            fig, ax = plt.subplots(figsize=(12, 8))
            messages = name == "messages_per_committed_txn"
            if messages:
                ax.barh(labels, rows[name], color=colors[0])
            else:
                left = 0
                for kind, color in zip(CATEGORIES, colors):
                    values = rows[kind + "_bytes_per_committed_txn"]
                    ax.barh(labels, values, left=left, label=kind.title(), color=color)
                    left = left + values
                ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.22), ncol=2, frameon=False)
            ax.margins(x=0.22)
            for label, value in zip(labels, rows[name]):
                text = f"{value:,.2f}" if messages else f"{value:,.0f}"
                ax.annotate(text, (value, label), xytext=(5, 0),
                            textcoords="offset points", va="center", fontsize=14)
            ax.invert_yaxis()
            ax.set_xlabel(xlabel)
            ax.xaxis.set_major_locator(plt.MaxNLocator(6, integer=not messages))
            ax.xaxis.set_major_formatter(lambda x, _: f"{x/1e6:g}M" if x >= 1e6 else
                                         f"{x/1000:g}k" if x >= 1000 else f"{x:g}")
            if len(panels) > 1:
                n, load, clients, threads, window, *group = layout
                title = f"n={n} · {load} outstanding ({clients}×{threads}×{load // (clients*threads)}) · window={window}"
                ax.set_title(title + (f" · group {group[0]}" if group else ""))
            ax.grid(axis="x", color="0.88", linewidth=.65)
            ax.set_axisbelow(True)
            ax.spines[["top", "right"]].set_visible(False)
            finish(fig, out, name + suffix, show, format_axes=False, dpi=150)


def write_report(study, out, frames, window, normalize, timeline, show, settings):
    if window:
        out = out / f"window-{window[0]}-{window[1]}"
    out.mkdir(parents=True, exist_ok=True)
    save(out / "settings.json", dict(window=window, normalize=normalize, **settings))
    for name, data in frames.items():
        if data is not None and not data.empty:
            data.to_csv(out / (name + ".csv"), index=False)
    trials, times, summary = frames["trials"], frames["seconds"], frames["summary"]
    if "crash_mode" in trials:
        trials[["trial", "mode", "crash_mode", "replicas", "in_flight", "repeat", "events",
                "crash_times_s", "verified_ids", "pre_crash_seconds", "pre_crash_ops_sec",
                "post_crash_seconds", "post_crash_ops_sec", "throughput_change_pct", "post_crash_zero_seconds"]].to_csv(
                    out / "post_crash.csv", index=False)
    elif "post_crash_ops_sec" in trials:
        trials[["trial", "mode", "replicas", "in_flight", "repeat", "events", "verified_ids",
                "post_crash_seconds", "post_crash_ops_sec", "post_crash_zero_seconds"]].to_csv(
                    out / "post_crash.csv", index=False)
    if study == "communication":
        communication_plots(summary, out, show)
    layouts = trials.groupby("placement_id", sort=False) if "placement_id" in trials else [(None, trials)]
    for layout, subset in layouts:
        dest = out / layout if layout else out
        dest.mkdir(exist_ok=True)
        if study in AXES:
            points = summary[summary.placement_id == layout] if layout else summary
            curves(study, points, dest, show)
        if timeline:
            timelines(study, subset, times, dest, show, None)
        if normalize:
            timelines(study, subset, times, dest, show, normalize)
    if frames.get("memory") is not None:
        memory_plots(frames["memory"], out, show)
    print("Saved", out)


def combined_report(reports):
    # Trial numbers restart on every launch. Remap the IDs in every raw table
    # together so independent time series can never be stitched together.
    parts = {}
    offset = 0
    for i, frames in enumerate(reports, 1):
        for name, data in frames.items():
            if name == "paired" or data is None or data.empty:
                continue
            data = data.assign(comparison_group=i)
            if name == "summary":
                first = frames["trials"].iloc[0]
                data = data.assign(revision=first.revision, source_sha256=first.source_sha256)
            if "trial" in data:
                data["trial"] += offset
            parts.setdefault(name, []).append(data)
        offset += len(frames["trials"])
    combined = {name: pd.concat(pieces, ignore_index=True) for name, pieces in parts.items()}
    summary = combined["summary"]
    combined["summary"] = summary.sort_values(["mode", "replicas", "in_flight", "read_percent"],
                                              ignore_index=True)
    trials = combined["trials"]
    # Preserve the window in exported series names and individual timeline labels.
    mixed_windows = trials.input_window_batches.nunique() > 1
    if mixed_windows:
        for data, column in ((combined["summary"], "series"), (trials, "trace")):
            data[column] += " · window=" + data.input_window_batches.astype(str) + " batches"
    duplicate = trials.duplicated(["trace", "repeat"], keep=False)
    if duplicate.any():
        trials.loc[duplicate, "trace"] += " · trial " + trials.loc[duplicate, "trial"].astype(str)
    if mixed_windows or duplicate.any():
        labels = trials.set_index("trial").trace
        for data in combined.values():
            if "trace" in data:
                data["trace"] = data.trial.map(labels)
    return combined


def analyze(study, platform="local", *, session=None, results=None, window=None, normalize=None,
            show=True, timeline=None):
    root = Path(session).expanduser().resolve() if session else latest(study, platform, results)
    if not root:
        print(f"No {platform} {study} session yet")
        return
    if timeline is None:
        timeline = study not in AXES and study != "communication"
    print("Reading", root)
    groups = result_groups(root, platform, study)
    if not groups:
        return None
    overview = platform == "gcp" and len(groups) > 1
    reports, settings, tables = [], [], []
    for i, manifest in enumerate(groups, 1):
        require(manifest["benchmark_version"] in (9, 10, 11, 12) and manifest["study"] == study and
                manifest["platform"] == platform and manifest["trials"], "Wrong study, platform or version")
        trials, times, memory, events = collect(root, manifest, window)
        summary = summarize(trials)
        frames = dict(trials=trials, seconds=times, summary=summary, memory=memory, events=events)
        # Compute all statistics within a single build and configuration.
        frames["paired"] = paired(trials)
        metadata = {k: manifest.get(k) for k in ("revision", "modified", "source_sha256", "environment")}
        out = root / "analysis"
        if len(groups) > 1:
            out /= f"group-{i:02d}"
            print("Revision", manifest["revision"][:8], "·", len(trials), "verified trials")
        if study in ("load", "client_vms", "outstanding", "outstanding_four_regions"):
            print("Verified loads", sorted(set(trials.in_flight)), "·", len(trials), "trials")
        write_report(study, out, frames, window, normalize, timeline, show and not overview, metadata)
        if not frames["paired"].empty:
            print("Matched Shabdiz gains by repeat are in paired.csv. Positive values favor Shabdiz.")
        if overview:
            reports.append(frames)
            settings.append(metadata)
        else:
            table = compact_summary(summary)
            tables.append(table.assign(comparison_group=i) if len(groups) > 1 else table)
    if not overview:
        return pd.concat(tables, ignore_index=True)

    combined = combined_report(reports)
    print("Combined overview ·", len(combined["trials"]), "verified trials")
    print("See summary.csv for revisions. Compare gains within matching builds and settings.")
    if len({comparison_key(m, m["trials"][0], include_source=False) for m in groups}) > 1:
        print("Deployment or experiment settings differ. Check the manifests before comparing results.")
    write_report(study, root / "analysis", combined, window, normalize, timeline, show, dict(groups=settings))
    result = compact_summary(combined["summary"].drop(columns="source_sha256"))
    return result.assign(revision=result.revision.str[:8])


def compact_summary(summary):
    compact = ["mode","replicas","input_window_batches","in_flight","repeats","throughput_ops_sec","mean_latency_ms"]
    if "median_throughput_ops_sec" in summary:
        compact += ["active_clients", "threads_per_client", "previous_client_vms", "throughput_change_pct"]
    return summary[[k for k in summary if k in compact or (k not in ("series", "replica_layout") and
            (k not in FACTORS and summary[k].notna().any() or summary[k].nunique()>1))]]
