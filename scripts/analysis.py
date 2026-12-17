"""Recompute results from raw ACK records. Separate incompatible configurations."""
import json
from pathlib import Path

import pandas as pd
import matplotlib.pyplot as plt

from .experiments import ROOT
from .records import verify, save
from .results import comparison_key, has_results, result_groups
from .studies import require

NAMES = {"shabdiz": "Shabdiz", "shabdiz_off": "Shabdiz (pipeline off)", "iths": "IT-HS (Part One)",
         "forget_it": "Forget-IT", "simple_it": "Simple-IT", "simple_it_bracha": "Simple-IT (Bracha)",
         "pbft_fixed": "PBFT (fixed)", "pbft_rotating": "PBFT (rotating)", "tetrabft": "TetraBFT"}
METRICS = {"throughput_ops_sec":"Throughput (ACK/s)", "mean_latency_ms":"Mean ACK latency (ms)"}
AXES = {"load":("in_flight","Outstanding requests"), "size":("replicas","Replicas"),
        "size_two_regions":("replicas","Replicas"),
        "pipeline":("delay_ms","One-way replica delay (ms)"),
        "delay":("delay_ms","One-way replica delay (ms)"), "reads":("read_percent","Reads (%)")}
FACTORS = ["replicas", "active_clients", "threads_per_client", "in_flight", "delay_ms", "read_percent",
           "collection_rounds", "remote", "memory_scenario"]


def latest(study, platform, results=None):
    root = Path(results or ROOT/"results").expanduser().resolve()/platform/study
    return root if has_results(root) else None


def read(path):
    return json.loads(path.read_text())


def size_fields(t):
    zones = t["replica_zones"]
    counts = [f"{zones.count(z)} in {z}" for z in dict.fromkeys(zones)]
    return dict(placement=" + ".join(counts), replica_layout=",".join(zones),
                client_placement=",".join(t["client_zones"]),
                per_thread=t["in_flight"] // t["client_threads"])


def label(t, study, timeline):
    parts = [NAMES[t["mode"]]]
    if timeline or study not in ("size", "size_two_regions"):
        parts.append(f"n={t['replicas']}")
    if "per_thread" in t:
        parts.append(f"{t['in_flight']} outstanding "
                     f"({t['active_clients']}×{t['threads_per_client']}×{t['per_thread']})")
    elif timeline or study != "load":
        parts.append(f"{t['in_flight']} outstanding")
    if timeline:
        if study in ("delay", "pipeline") or (study=="collection_latency" and not t["remote"]):
            parts.append(f"{t['delay_ms']:g} ms")
        if study=="reads":
            parts.append(f"{t['read_percent']}% reads")
        if study.startswith("collection"):
            parts.append(f"{t.get('observed_rounds', 0)}/{t['collection_rounds']} collections")
        if t["remote"] and study != "size_two_regions":
            parts.append(t["remote"])
        if study=="memory":
            parts.append(t["memory_scenario"].replace("_"," "))
    return " · ".join(parts)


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
            if t["platform"] == "gcp" and t["study"] in ("size", "size_two_regions"):
                row.update(size_fields(t))
            row.update(trial=index, original_trial=t["trial"], result_folder=str(folder.relative_to(root)),
                       created_utc=manifest["run_dates"][index - 1] if "run_dates" in manifest else manifest.get("created_utc"))
            row.update(analysis_start=left, analysis_end=right, delay_ms=t["replica_delay_us"]/1000,
                       acked_ops=total, throughput_ops_sec=total/(right-left),
                       mean_latency_ms=a.latency_sum_us.sum()/(1000*total),
                       zero_seconds=int((a.acked_ops==0).sum()), revision=manifest["revision"],
                       source_sha256=manifest["source_sha256"])
            if t["events"]:
                after = a[a.second > max(sec for sec,node in t["events"])+1]
                row.update(post_crash_seconds=len(after),post_crash_zero_seconds=int((after.acked_ops==0).sum()),
                           post_crash_ops_sec=after.acked_ops.mean())
            if t["protocol"]!="shabdiz" or not r["proposals"]:
                row["early_proposal_pct"] = None
            row["series"] = label(row, t["study"], False)
            row["trace"] = label(row, t["study"], True)
            tags = dict(trial=index, repeat=t["repeat"], trace=row["trace"], mode=t["mode"])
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
    for cols in ([*FACTORS,"mode","repeat"], ["trace","repeat"]):
        require(not trials.duplicated(cols).any(), "Ambiguous trial or plot labels. Separate load layouts.")
    return trials, pd.concat(times), (pd.concat(memory) if memory else None), (pd.concat(events) if events else None)


def paired(trials):
    """Pair on load layout, placement, delay, read mix and repetition."""
    keys = [*FACTORS,"repeat"]
    if "replica_layout" in trials:
        keys += ["replica_layout", "client_placement", "batch_size", "duration",
                 "analysis_start", "analysis_end", "lead", "hints", "catch_up"]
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
    metrics = [*METRICS, "early_proposal_pct","post_crash_ops_sec","observed_rounds",
               "peak_rss_mib","peak_retained_ballots"]
    stats = {"repeats":("repeat","size")}
    for k in metrics:
        if k in trials and trials[k].notna().any():
            stats[k] = (k,"mean")
            stats[k+"_sd"] = (k,"std")
    groups = ["mode", "series", *FACTORS]
    if "replica_layout" in trials:
        groups += ["per_thread", "placement", "replica_layout", "client_placement"]
    return trials.groupby(groups, sort=False, dropna=False).agg(**stats).reset_index()


def finish(fig, out, name, show):
    for ax in fig.axes:
        ax.grid(axis="y", color="0.88", linewidth=.65)
        ax.spines[["top","right"]].set_visible(False)
        ax.legend(frameon=False, fontsize=8, loc="upper left", bbox_to_anchor=(1.01,1))
    for ext in ("png","pdf"):
        fig.savefig(out/(name+"."+ext), dpi=180, bbox_inches="tight")
    if show:
        from IPython.display import display
        display(fig)
    plt.close(fig)


def curve_segments(summary):
    """Draw the load overview by protocol and replica count, independent of run metadata."""
    if "comparison_group" not in summary:
        return [(g, dict(label=name, marker="o")) for name, g in summary.groupby("series", sort=False)]

    segments = []
    for i, (_, points) in enumerate(summary.groupby(["mode", "replicas"], sort=False)):
        points = points.sort_values("in_flight")
        style = dict(label=points.series.iloc[0], color=f"C{i % 10}", marker="o")
        # Keep every verified point. Never average or pick between different
        # layouts at the same total load just to draw a line.
        repeated = points.in_flight.duplicated(keep=False)
        if not repeated.all():
            segments.append((points[~repeated], style))
        if repeated.any():
            loads = sorted(set(points.loc[repeated, "in_flight"]))
            print(style["label"], "has multiple measurements at loads", loads, "shown as separate markers.")
            label = style["label"] if repeated.all() else "_nolegend_"
            segments.append((points[repeated], dict(style, linestyle="none", label=label)))
    return segments


def curves(study, summary, out, show):
    x,xlabel = AXES[study]
    segments = curve_segments(summary)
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
            ax.set_title(" / ".join(dict.fromkeys(summary.replica_layout.iloc[0].split(","))))
        finish(fig,out,metric,show)
    if study=="load":
        fig,ax = plt.subplots(figsize=(7,3.6))
        for g, style in segments:
            g = g.sort_values(x)
            ax.plot(g.throughput_ops_sec,g.mean_latency_ms,markersize=4,**style)
            for r in g.itertuples():
                ax.annotate(str(r.in_flight),(r.throughput_ops_sec,r.mean_latency_ms),
                            textcoords="offset points",xytext=(3,5),fontsize=7)
        ax.set(xlabel="Throughput (ACK/s)",ylabel="Mean ACK latency (ms)")
        finish(fig,out,"throughput_vs_latency",show)


def timelines(study, trials, times, out, show, normalize):
    # Keep repetitions separate. Averages can hide outages and shift event times.
    groups = ["repeat"]
    if study=="load":
        groups.append("in_flight")
    elif study in ("size", "size_two_regions"):
        groups.append("replicas")
    elif study=="reads":
        groups.append("read_percent")
    elif study in ("delay", "pipeline"):
        groups.append("delay_ms")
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
                if r.collection_rounds:
                    ax.axvline(r.first_collect_s,ls=":",lw=1,color=line.get_color())
            first = rows.iloc[0]
            for sec,node in first.events:
                ax.axvline(sec,ls="--",lw=1,color="0.35")
                ax.text(sec,1.01,f"R{node}",transform=ax.get_xaxis_transform(),fontsize=8)
            ax.set(xlabel="Elapsed client time (s)",ylabel="Ratio to baseline" if normalize else ylabel,
                   ylim=(0,None), xlim=(0,first.duration+.15))
            prefix = "normalized" if normalize else "timeline"
            suffix = "_".join(f"{k}-{first[k]}" for k in groups)
            finish(fig,out,f"{prefix}_{field}_{suffix}",show)


def memory_plots(memory, out, show):
    for rep, group in memory.groupby("repeat"):
        for x,xlabel in [("elapsed_s","Elapsed client time (s)"),("view","View")]:
            for y,ylabel in [("rss_mib","Resident memory (MiB)"),("retained_ballots","Retained ballots")]:
                fig,ax = plt.subplots(figsize=(7,3.5))
                for name,g in group.groupby("trace",sort=False):
                    ax.plot(g[x],g[y],label=name,linewidth=1.4)
                ax.set(xlabel=xlabel, ylabel=ylabel, ylim=(0,None))
                finish(fig,out,f"{y}_by_{x}_repeat-{rep}",show)


def analyze(study, platform="local", *, session=None, results=None, window=None, normalize=None,
            show=True, timeline=None):
    root = Path(session).expanduser().resolve() if session else latest(study,platform,results)
    if not root:
        print(f"No {platform} {study} session yet")
        return
    print("Reading", root)
    groups = result_groups(root, platform, study)
    overview = platform == "gcp" and study == "load" and len(groups) > 1
    tables = []
    for i, manifest in enumerate(groups, 1):
        out = root / "analysis"
        if len(groups) > 1:
            out /= f"group-{i:02d}"
            print("Separate comparison group", i, "·", manifest["revision"][:12], "·", out)
        summary = analyze_group(root, manifest, out, study, platform, window, normalize, timeline, show,
                                overview=overview)
        if len(groups) > 1:
            summary = summary.assign(comparison_group=i)
        if overview:
            summary = summary.assign(revision=manifest["revision"], source_sha256=manifest["source_sha256"])
        tables.append(summary)
    if not tables:
        return None
    result = pd.concat(tables, ignore_index=True)
    if overview:
        out = root / "analysis"
        if window:
            out /= f"window-{window[0]}-{window[1]}"
        out.mkdir(parents=True, exist_ok=True)
        # Concatenate already summarized points. Never pool repeats or pair across groups.
        result = result.sort_values(["mode", "replicas", "in_flight"], ignore_index=True)
        result.to_csv(out / "summary.csv", index=False)
        print("Connected load overview ·", out)
        print("Lines span runs. See summary.csv for each point's revision and the per-run folders for paired gains.")
        settings = {comparison_key(m, m["trials"][0], include_source=False) for m in groups}
        if len(settings) > 1:
            print("Deployment or experiment settings differ between runs. Check the manifests before comparing loads.")
        curves(study, result, out, show)
        result = compact_summary(result.drop(columns="source_sha256"))
        result = result.assign(revision=result.revision.str[:8])
    return result


def analyze_group(root, manifest, out, study, platform, window, normalize, timeline, show, *, overview=False):
    require(manifest["benchmark_version"]==9 and manifest["study"]==study and
            manifest["platform"]==platform and manifest["trials"], "Wrong study, platform or version")
    trials,times,memory,events = collect(root,manifest,window)
    summary = summarize(trials)
    if study == "load":
        print("Verified loads", sorted(set(trials.in_flight)), "·", len(trials), "trials")
    pairs = paired(trials)
    if window:
        out = out/f"window-{window[0]}-{window[1]}"
    out.mkdir(parents=True,exist_ok=True)
    save(out/"settings.json", dict(window=window,normalize=normalize,revision=manifest["revision"],
                                    modified=manifest["modified"], source_sha256=manifest["source_sha256"],
                                    environment=manifest.get("environment")))
    for name,data in [("trials",trials), ("seconds",times), ("summary",summary),
                      ("paired",pairs), ("memory",memory), ("events",events)]:
        if data is not None and not data.empty:
            data.to_csv(out/(name+".csv"),index=False)
    if "post_crash_ops_sec" in trials:
        trials[["trial","mode","replicas","in_flight","repeat","events","verified_ids",
                "post_crash_seconds","post_crash_ops_sec","post_crash_zero_seconds"]].to_csv(
                    out/"post_crash.csv",index=False)
    if study in AXES:
        curves(study,summary,out,show and not overview)
    if timeline is None:
        timeline = study not in AXES
    if timeline:
        timelines(study,trials,times,out,show,None)
    if normalize:
        timelines(study,trials,times,out,show,normalize)
    if memory is not None:
        memory_plots(memory,out,show)
    print("Saved",out)
    if "observed_rounds" in trials and (trials.observed_rounds.fillna(0)!=trials.collection_rounds).any():
        print("Observed collection counts differ from the requested windows. See trials.csv and events.csv.")
    if not pairs.empty:
        print("Matched Shabdiz gains by repeat are in paired.csv. Positive values favor Shabdiz.")
    elif "replica_layout" in trials:
        print("All loads are plotted. No matching Shabdiz pairs for these settings.")
    return summary if overview else compact_summary(summary)


def compact_summary(summary):
    compact = ["mode","replicas","in_flight","repeats","throughput_ops_sec","mean_latency_ms"]
    return summary[[k for k in summary if k in compact or (k not in ("series", "replica_layout") and
            (k not in FACTORS and summary[k].notna().any() or summary[k].nunique()>1))]]
