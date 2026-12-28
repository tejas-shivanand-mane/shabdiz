# Shabdiz benchmark reference

See the [README](../README.md) for installation and a four-replica verification run.
Run all commands in this guide from the repository root.

## Benchmark scope

Use these labels when comparing implementations. The benchmark measures
client acknowledgments for individual requests. Writes use a common replicated log.
The synthetic read workload acknowledges reads without performing a lookup.
The protocol paths and their limitations are described below.

| Series | Protocol reference | Scope of this implementation |
| --- | --- | --- |
| Shabdiz on / off | Algorithms 1 and 2, `10.2 | On allows proposing over the prepared parent. Off gates the fast proposal on local parent commit, while retaining early view advancement. Catch-up reports are independently configurable. |
| IT-HS | [Blog Part One](https://decentralizedthoughts.github.io/2021-09-20-information-theoretic-hotstuff-it-hs-part-one/) | One agreement per batch, full values, synchronized views, fixed initial leader by default. |
| Forget-IT | [Algorithm 1](https://eprint.iacr.org/2026/355) | Repeated agreement instances with rotating initial leaders, ordered connections and in-memory retention. |
| TetraBFT | [``3.2 and 6.2](https://arxiv.org/pdf/2405.02615) | Multi-shot path with bounded suffix recovery, one coordinator per retry view and combined evidence. |
| Simple-IT (Opt-RBC / Bracha) | [Figures 2 and 4](https://arxiv.org/abs/2606.14404) and [Opt-RBC Figure 1](https://arxiv.org/pdf/2505.02761#page=4) | Non-speculative, input-driven, with digest broadcasts and proposal retrieval. |
| PBFT fixed / rotating | [Castro and Liskov, ``4–5](https://pdos.csail.mit.edu/archive/6.824-2007/papers/castro-practicalbft.pdf) | Signed, one active slot. Fixed retains the primary. Rotating adds a scheduled certified handoff after every batch. |

Use `n = 3f + 1` across protocols. The target failure model is crash-stop
with a live client, connected survivors and gaps within retained history.
All protocols use authenticated TLS for consensus. Hashes, compact value
references, the client confirmation rule and the replica input window
are implementation choices. These trials cannot establish information-
theoretic security, Byzantine client guarantees or restart safety.

**Benchmark version 12** broadcasts requests asynchronously and waits for
`f + 1` replies from distinct replicas. Earlier runs counted a single reply.
The new rule changes both the completion time and the volume of reply traffic.
Rerun client-load calibration and comparisons. Batch selection, voting,
consensus quorum and finalization rules are unchanged.

The notebooks use the newest benchmark version in each study. Version 11
used sequential socket writes and the same leader-selected batches. Version
10 required fixed contributions from each client and version 9 also sampled
only three keys. Archive a study before rerunning it to keep both versions
of the same cases. Use `RESUME=False` when replacing selected older cases.

## Experiment notebooks

| Environment | Launch | Analyze |
| --- | --- | --- |
| Linux loopback | [RunLocal.ipynb](../RunLocal.ipynb) | [PostProcessLocal.ipynb](../PostProcessLocal.ipynb) |
| Google Compute Engine | [RunGCP.ipynb](../RunGCP.ipynb) | [PostProcessGCP.ipynb](../PostProcessGCP.ipynb) |

Each study is one self-contained code cell. Open any of the four notebooks
in a fresh Python 3.10+ Jupyter kernel with pandas and Matplotlib. Edit
**Settings to edit** at the top of the cell and run just that cell.
There is no setup cell or dependency on `scripts/`. Changes in one cell
apply only to that study.

* In a run notebook, **Experiment loop** follows the imports. The same
  cell builds the trial list, starts the processes, verifies the logs and
  saves the results. The GCP cell includes the supervisor sent to each VM.
* In a postprocessing notebook, leave `SESSION=None` to read the matching
  experiment folder. Edit **Plot labels and figures** just below the imports.
  You can regenerate plots offline with only the notebook and that folder.
  The raw files stay unchanged.

Previews run offline. Actual trials use the C++ benchmark and OpenSSL.

* **Local** runs build the files on disk, including saved, uncommitted edits.
  With `REPO=None`, the kernel's working directory must contain `Makefile`
  and `src/main.cpp`. Set `REPO` to your local Shabdiz directory if you run
  Jupyter elsewhere. The cells never fetch or switch revisions.
* **GCP** runs fetch the latest GitHub `main` once per study. Push benchmark
  edits to `main` before launching. The controller sends the same Git bundle
  to every VM, including clients added later. Each VM builds in its existing
  Shabdiz checkout. The next execution fetches `main` again.

Run `python3 tests/notebooks.py` from the repository to compare all
default notebook plans and configurations with the command-line code.

### Local experiments

[RunLocal.ipynb](../RunLocal.ipynb) and [PostProcessLocal.ipynb](../PostProcessLocal.ipynb)
have the same seven studies in the same order. The first five default to four replicas.
The run cells build, execute, verify and plot when `EXECUTE=True`. Use
`EXECUTE=False` to inspect a plan. All seven plans together schedule
142 trials and 1,238 seconds of workload, plus 36 seconds of launch lead, build, setup, drain and plotting time.

| Cell | Default run | Main outputs |
| --- | --- | --- |
| 1. Throughput over time | All eight modes, 400 outstanding writes, 23 s per mode | Confirmed operations per second, `throughput_by_second.csv` |
| 2. Role-based crashes | Same workload, target replica 1 from 12 s, verify replicas 2–4 | Non-leader and leader panels, observed exits in `events.csv`, rates in `post_crash.csv` |
| 3. Collection | Shabdiz, 300 outstanding, force 0, 5, 50, 100 or 300 rounds after 5 s | Throughput, latency and collection events |
| 4. Memory | Shabdiz, 200 outstanding, sample replica 2 in four pruning and vote scenarios | Resident memory and retained ballots by elapsed time and view |
| 5. Pipelining | Shabdiz on and off, 400 outstanding, 0, 5 and 10 ms added one-way delay, three repetitions | Throughput, latency and paired gains by delay in `pipeline_summary.csv` |
| 6. One-way delay | Shabdiz, TetraBFT and Forget-IT at 4 and 16 replicas, three repetitions | Throughput, mean completion latency, observed delay and empty proposals in `summary.csv` |
| 7. Replica communication | Nine modes, 10 replicas, 300 outstanding writes, 23 s per mode | Bytes per committed transaction, category breakdown and message counts |

The first two cells cover Shabdiz, IT-HS, both PBFT primary policies,
TetraBFT, both Simple-IT variants and Forget-IT. They exclude the first
two seconds from the summary and show the entire timeline. The failure
table compares [2, 12) with [13, 23) if the exit occurs during second
[12, 13). A later exit shifts the analysis boundaries. Each surviving replica must verify the same history.

Cell 5 alternates the first mode and reverses the delay order on
even repetitions. It matches on and off trials within each repetition.
It computes throughput gain as `100 × (on / off − 1)` and latency reduction
as `100 × (1 − on / off)`. The plots show sample standard deviations.
The comparison uses the configured delay on remote consensus traffic only.

Cell 6 runs 90 trials. The four-replica sweep uses load `(1, 2, 200)` at
0, 0.5, 1, 5, 10 and 25 ms. The 16-replica sweep uses `(2, 2, 125)` at
0, 5, 10 and 15 ms. Edit or remove entries in `OPTIONS["sweeps"]`.
Each trial warms up for one second and measures three seconds. The cell
rotates the protocol order and reverses the delay order on even repetitions.
Only [remote consensus frames](#injected-network-delay) receive added delay.
The figures under `results/local/delay/analysis/` show means and full ranges
across repetitions. Check `observed_delay_ms` against the target `delay_ms`
in `summary.csv`. Scheduling can increase the actual delay on a busy host.

For a quick smoke test, add the following after `OPTIONS` in the first cell.

```python
OPTIONS.update(protocols=["shabdiz", "forget_it"],
               sizes=[4], loads=[(1, 2, 100)], repeats=1,
               start=1, end=6, duration=6)
```

A load is (client processes, YCSB threads per process, slots per thread).
The example shares 200 slots across two threads in a single process. Every request travels
individually. Replica-side batches default to 100 writes. Increasing the
thread count while keeping the slots per thread fixed increases total concurrency.
Local comparisons rotate protocol order across repetitions. Run one study
at a time on a host. The short defaults are smoke tests. With the default
IT-HS delay bound, use long windows covering many batches for actual comparisons.

### GCP study coverage

[RunGCP.ipynb](../RunGCP.ipynb) defines twelve studies. The reference plans
in [studies.py](../scripts/studies.py) run 110 trials. Preview the notebook
settings before launching because saved selections can differ. Section 10 uses four repetitions. Other sections use one.
Intervals use elapsed client seconds.
Collection and memory summaries use the full workload.

| Study | Default plan | Duration and measurement | Trials |
| --- | --- | --- | ---: |
| 1A. Client VM count | Four protocols, n=16, 4 and 8 client VMs, 800 outstanding | 210 s, [150, 210) | 8 |
| 1B. Outstanding requests | Same protocols and replicas, 4 client VMs, 200 / 400 / 600 / 800 / 1000 / 1200 outstanding | 210 s, [150, 210) | 24 |
| Size | Forget-IT and Shabdiz, n=49 / 31 / 16 / 7 / 4, 200 outstanding | 210 s, [150, 210) | 10 |
| 3A. Outstanding requests across four regions | Shabdiz, Forget-IT and TetraBFT, n=16, 4 client VMs, 400 / 600 / 800 outstanding | 160 s, [90, 150) | 9 |
| 3B. Size across four regions | Shabdiz, Forget-IT and TetraBFT, four replicas per region, 600 outstanding, one seeded layout | 160 s, [90, 150) | 3 |
| Crashes | Shabdiz, n=10, stop replicas 5, 6, 7 at 100, 120, 140 s | 210 s, [0, 210) | 1 |
| Replica communication | Nine modes, n=10, 300 outstanding writes | 210 s, full run for traffic, [110, 150) for ACKs | 9 |
| Collection rounds | n=10, unforced control and 5 / 50 / 100 / 300 forced views after 90 s | 180 s | 5 |
| Collection by placement | n=10, five replicas and client in us-west1-b, five replicas in each selected zone, 5 views after 100 s | 210 s | 5 |
| Collection by size | n=24 / 16 / 8 / 4, 50 views after 90 s | 180 s | 4 |
| Memory | n=4, replica 2, no pruning / normal pruning / periodic vote loss / periodic pruning pauses, 300 outstanding | 360 s | 4 |
| Uniform one-way delay | Shabdiz and TetraBFT, n=16, 600 outstanding, 0 / 5 / 10 / 15 ms added in one zone | 160 s, [90, 150) | 32 |

The latency placements include europe-west3-c, northamerica-northeast2-b,
asia-northeast1-b, asia-south1-c and a same-zone control in us-west1-b.
Report the placements or measure RTTs separately.

For forced collection, `after` is the earliest trigger time on client 0's
monotonic workload clock, including warmup. The client tags the sender field
of one ordinary write. When this write commits in view `v`, every replica
uses the existing collection hook for views `v + 3` through `v + 2 + rounds`.
The pipeline may already have entered `v + 2`. No extra messages are sent.
With `rounds=0` the client sends no marker.

The verifier requires one common trigger and start view, a matching collection
and slow proposal in every scheduled view, and consecutive execution through
the final view on every replica. Rerun older timer-based trials with resume
disabled. In `trials.csv`, `collection_trigger_s` records the client marker,
`first_collect_s` the first collection and `collection_complete_s` the latest
replica completion. The plots shade the interval between the latter two.
Replica timestamps are relative to client start and subject to clock skew.
The one-second ACK buckets can smooth out short interventions.

Memory perturbations start at view 30,000, repeat every 10,000 views and
last 3,000 views. Shorten this schedule for a small smoke test.

#### Selecting client concurrency

Sections 1A and 1B default to Shabdiz, Forget-IT, TetraBFT and
Simple-IT. Edit `protocols` to select other modes. Each VM runs one client
process and two YCSB threads by default. The controller computes slots per
thread as `outstanding / (client_vms × threads_per_client)` for each point.
Use totals that divide evenly. The preview lists each derived layout.
The previous `results/gcp/load/` folder stays separate.

**1A. Check client capacity.** The eight-trial screening run compares eight
and four VMs with 800 outstanding requests in total. It completes every
selected mode and repetition on the larger fleet before releasing surplus
clients. Postprocessing reads `results/gcp/client_vms/` and plots each
total separately against the number of active clients. Within each build
and deployment, `throughput_change_pct` compares median throughput to the
next smaller tested count at that total. A blank means no smaller
comparable count was measured. The additional table reports the largest
gain across plotted protocols for each matched doubling at a fixed load.
`below_5_pct` means every one of those gains was below 5%.

For a wider check, set `client_vms=[2, 4, 8]` and `outstanding=[400, 800]`.
If gains from doubling client VMs are small across all protocols (for
example, below 5%), check latency, run variability and client CPU and
network utilization before settling on the smaller count. A single point
cannot rule out a bottleneck at other loads or sizes. To check a larger
system, set `sizes=[49]` and repeat the comparison.

**1B. Sweep concurrency.** Set `client_vms` to the count chosen from 1A.
The default of four VMs is provisional. With eight VMs and two threads
per VM, use totals divisible by 16, for example `[400, 800, 1200, 1600]`.
Postprocessing reads `results/gcp/outstanding/`. Each curve keeps the client
layout fixed. Alongside means and standard deviations, `summary.csv` gives
median throughput and the median of the trial mean latencies. Within each
matching configuration, `load_candidate` flags the smallest tested load
reaching 95% of the highest median throughput when at least two loads are
available. Sections 1B and 3A show a compact table for the plotted protocols
and print a copyable `protocol_loads` dictionary for each group with a choice
for every plotted protocol. Different tested loads or repeat counts trigger a
warning. Each choice uses that protocol's own tested loads. Check latency,
extend a still-rising curve and repeat promising points before selecting a
load. Copy the chosen `(active_clients, threads_per_client, slots_per_thread)`
into later studies.

Freeze the selected tuples to measure how that tuning transfers to new
scenarios. Report the tuples on the figures. A change in replica count,
network delay, read mix or failures can move the throughput plateau.
Include a matched-concurrency control and check representative settings
with a wider sweep before claiming peak capacity. Always match loads
and client placement for the Shabdiz pipeline on/off comparison.

#### System size with per-protocol loads

In sections 2, 3B and 10 of [RunGCP.ipynb](../RunGCP.ipynb), edit `protocols`
and `protocol_loads` in the cell you plan to run. Each tuple gives the
client VM count, YCSB threads per VM and slots per thread.
Their product is the total outstanding load. For example, these settings
run Forget-IT at 300, both Shabdiz modes at 400 and TetraBFT at 600.

```python
OPTIONS.update(
    protocols=["forget_it", "shabdiz", "shabdiz_off", "tetrabft"],
    protocol_loads={
        "forget_it": (2, 2, 75),
        "shabdiz": (1, 2, 200),
        "shabdiz_off": (1, 2, 200),
        "tetrabft": (2, 2, 150),
    },
)
```

Modes without an override use `loads`. Section 2 defaults to 200 outstanding,
with overrides of 100 for IT-HS and 600 for TetraBFT. Sections 3B and 10
default to 600 outstanding per protocol. Section 3B uses four clients and
section 10 uses two, each with two threads.
Set `protocol_loads={}` to use a common load or sweep several common loads.
Keep the total at least one batch. Clients can contribute unequal numbers
of writes. Forget-IT requires n = 3f + 1.

Section 3B uses `loads=[(4, 2, 75)]` by default. With batches of 100,
600 outstanding requests can fill six batches. Keep `input_window_batches=14`
for every protocol. The replica window bounds how many unexecuted write batches a leader
can propose along one chain. It does not increase client load.

Each sweep builds one fleet at the largest size. It finishes every
selected protocol, load, layout, delay and repetition before moving to the next smaller
size. With 49 → 31 → 16 → 7 → 4, it deletes 18, 15, 9 and 3 replica VMs
respectively. Surviving VMs keep their binaries. Each measurement starts
fresh processes with new keys and logs. The maximum client VM count among
selected modes stays provisioned. Idle clients remain billable and send
no traffic. The preview shows the client pool, active clients, load and
planned deletions. The runner deletes the remaining fleet on exit.

#### Four-region placement and uniform delay

Section 3A repeats the 1B calibration on real four-region paths. All nine
default trials reuse 16 replica VMs and four client VMs, with no injected delay.
The three loads give 50, 75 and 100 slots per thread. Review the figures and
`load_candidate` in `results/gcp/outstanding_four_regions/analysis/summary.csv`.
The 95% rule is applied separately for each protocol, placement, client layout
and matching build and deployment. Check latency and repeat promising points.
Extend the sweep if throughput is still rising at 800.

Copy the selected tuples to `protocol_loads` in 3B. Section 3B defaults to
600 requests on four clients to match the midpoint of 3A. Earlier runs
used two clients at the same total. To reproduce that layout use
`loads=[(2, 2, 150)]` in 3B and `client_vms=2` in 3A. Each cell starts and
cleans up its own fleet. Keep placement and timing settings consistent.

Choose four distinct regions on the same VPC. Edit these entries in both cells.

```python
regions=("us-central1", "us-west1", "us-east1", "us-east4"),
zone_suffixes=("c", "b", "b", "a"),
```

Each region uses the corresponding zone letter. You can also enter a full
zone such as `us-central1-c` in `regions` to override its letter. The preview
labels the zones A, B, C and D in the specified order.

The default `placements=["randomized"]` assigns four of the 16 replicas to
each region. Replica 1 stays in A. The remaining
IDs are shuffled using `placement_seed=42` and the system size. All protocols
use the same assignment. Clients default to A. Set `client_zones` to move them.
For other sizes, the first regions receive any remainder, one replica each.
Optional `alternating` cycles through ABCD and `contiguous` groups IDs by region.
Physical VM slots cycle through ABCD, so changing layouts reuses the fleet.
Each trial records the mapping in `hosts.json`.

Section 3B of `PostProcessGCP.ipynb` saves throughput and latency figures
under `results/gcp/size_four_regions/analysis/`. A single size and load per
protocol produces bars. Sweeps use curves. The tables include `zone_order`,
`placement_id`, `replica_layout` in ID order and `client_placement`.
Only matched trials enter `paired.csv`. Earlier `size_two_regions` results
remain separate.

Sections 3 and 10 share timing and VM types. When you increase `repeats`,
the first protocol rotates and even repetitions reverse placement or delay
order. The workload seed is the repetition number.

Section 10 keeps all VMs in one zone and varies `delays` in milliseconds.
It [delays remote consensus frames](#injected-network-delay) only.
Use the 0 ms point as the same-zone control. Compare `observed_delay_ms`
with the configured `delay_ms` in `results/gcp/delay/analysis/summary.csv`.
The observed value includes scheduling overhead over the whole trial and
excludes network transit. Report this experiment separately from real
four-region measurements. Neither experiment measures RTT.

### Replica communication

Run section 7 locally or section 5 on GCP. Both preview by default. Each
uses one client with two threads, 150 slots per thread, batches of 100
writes and a 14-batch replica input window. All nine modes use the same load.
The GCP cell reuses one fleet. The new study writes under
`results/<platform>/communication/`. Existing read trials are untouched.

Only these cells set `communication_counters on`. On a standalone run,
use that configuration line or `scripts/local.py --communication-counters on`.
The transport counts each completed consensus frame once per remote
destination, including its four-byte length prefix, tag, value and proofs.
A broadcast to nine connected peers therefore counts nine messages if
all writes succeed. Counts exclude self-delivery, clients, handshakes,
incomplete writes and transport overhead such as TLS, TCP or retransmissions.
A successful local write does not establish that a peer processed the frame.

Each frame belongs to one category by its wire type. Replays of ordinary
proposals and votes retain their category. Recovery includes scheduled
view changes and can be nonzero in healthy runs.

| Mode | Proposal | Voting | Recovery | Control |
| --- | --- | --- | --- | --- |
| Shabdiz, either pipeline setting | Fast and slow proposals | Prepare, Commit | Collection (Collect, Send, Echo, Ready), Wish, GetBlock, BlockData | Committed, LeaderPool, PoolReady |
| Forget-IT | Prepare | Vote1, Vote2 | Echo1–3, catch-up requests | — |
| IT-HS | Propose | Echo, Accept, Lock, Commit | — | Start, Suggest |
| TetraBFT | Proposal, Retry | Vote, Revote | Change, Evidence | — |
| Simple-IT, either variant | Proposal | Echo, Vote, Ack, Ready, Commit | Timeout, Accept, Fetch, Relay | — |
| PBFT, either primary policy | Proposal | Prepare, Commit | ViewChange, NewView, Fetch, Decision | Status |

Each trial requires one final `[COMMUNICATION]` record from every replica.
`communication.csv` contains the per-replica counts. `verified.json` stores
their sums. The four byte categories must add up to `total_bytes`.
Divide both `total_bytes` and `total_messages` by the verified `executed_ops`
count for the full run, including warmup, cooldown and drain. This excludes incomplete tail
batches from the denominator. The ACK window only affects performance
metrics. Compare normalized costs because protocols can complete different
numbers of writes in the same time.

The matching postprocessing cell writes per-trial measurements to
`analysis/trials.csv` and means and sample standard deviations to
`analysis/summary.csv`. It normalizes each repetition before averaging.
Both postprocessing notebooks display the summary table and a single
figure for the selected `PROTOCOLS`. Panel (a) shows bytes per committed
transaction stacked by category. Panel (b) shows messages per committed
transaction in the same row order. The figure is saved as
`analysis/communication_per_committed_txn.pdf` and `.png`. The tables
retain raw totals for every verified mode. With `RESUME=False`, GCP section 5
replaces each selected configuration when its first repetition starts.
Use `RESUME=True` to skip matching, fully verified configurations.

### Data and figures

The notebooks use 12 × 8 inch figures at 150 DPI with a 28.8 pt base font,
24.48 pt ticks, 21.6 pt legends and 30.24 pt titles. Tight export bounds
include external legends and can change the saved image dimensions.


Both local and GCP runs store data under
`results/<platform>/<study>/<protocol>/<configuration>/repeat-01/`.
A configuration includes the replica count, total load, client layout
and the study's varying settings. Examples include read percentage,
crash schedule and role, collection rounds, memory scenario, zones and delay.
Pipeline modes use separate `shabdiz` and `shabdiz_off` folders.

To retry one point in GCP section 1B, keep the original timing and place
this after the `OPTIONS` definition.

```python
OPTIONS.update(protocols=["tetrabft"], sizes=[16], client_vms=4, outstanding=[400])
```

With `zone="us-central1-c"`, the selected folder is
`results/gcp/outstanding/tetrabft/n16_load400_4x2x50_us-central1-c/`.
Each of four client VMs shares 100 slots across two threads. In section 1A,
use a list such as `client_vms=[4]` to retry a single VM count.
Preview with `EXECUTE=False` to see `new`, `replace` or `retry`. By default
every selected combination runs. Narrow the lists to replace specific cases.

The trial plan records the replica input window. Changing the window
and rerunning the same case replaces its previous files. Statistics stay
separate by window. The overview plots in 1B and 3A connect distinct
outstanding request counts for each protocol and client layout. A figure
note identifies points measured with different input windows. Use the
matching configuration reports for controlled comparisons. Analysis skips
folders from the old window-suffixed layout. Plans without a window setting use the earlier two-batch default.

To continue **any GCP study** after an interruption, leave `OPTIONS`
unchanged and set `RESUME=True`. Preview with `EXECUTE=False` and then
set `EXECUTE=True` to launch the remaining cases. The cell checks saved
plans and revalidates raw logs before skipping completed cases, even
if GitHub has moved to a newer revision. It restarts incomplete cases
from repetition one so all repetitions of a case use the same build.
If nothing remains, it makes no cloud calls. With different trial
settings at the same path, select that case with `RESUME=False` to
replace it. A failed provisioning step leaves the old case intact.

**Each combination is cleared when its first repetition starts**, including
old repetitions if you lower `repeats`. Changing timing, source or batch
size alone replaces that combination. Copy the study first to keep both
versions. Unselected combinations and those the loop never reaches stay
intact. Run one copy of a study at a time.

Each configuration has its own `manifest.json` with the trial plan, creation
time, revision, source hash and deployment settings. Its repetition folders
contain the exact plan, configuration, logs and verification status.
`_run/` holds the latest launch plan and, for GCP, the fleet record, build
logs and source archive. Starting a trial invalidates the study's generated
`analysis/` folder. Rerun postprocessing to regenerate it.

With `SESSION=None`, postprocessing discovers saved combinations, lists
failed or unfinished trials, and rechecks the raw logs for verified trials.
It separates incompatible builds, deployment settings and workload controls
into `analysis/group-01/`, `group-02/`, etc. Each row in `trials.csv` records
its original trial number and result folder. Only matched repetitions
contribute to paired gains. To read a complete archived version 9 study
with numbered trial folders, set `SESSION` to its original study folder.
The new layout does not import numbered trials.

For **all GCP studies**, the overview directly under `analysis/` covers
verified cases across launches. Calibration, size and uniform delay
plots connect measured points in axis order for each series. Multiple
measurements at the same coordinate appear as separate markers. Timelines
and memory plots keep each trial's samples together and repetitions
separate. Different crash schedules get separate plots.

Check the revision and source hash in the combined `summary.csv` and
the saved manifests before interpreting trends. Hardware, code and
timing changes can affect performance. Averages and paired gains remain
separate for each build and configuration.

Use `WINDOW=(start,end)` to recompute client metrics with a different
half-open measurement window and `TIMELINE=True` for per-second plots.
Change `FIGSIZE`, `DPI` and `FORMATS` at the top of the cell to control figure
exports. Use `FORMATS=()` to display figures without saving image files.

The `analysis/` folder includes trials.csv, summary.csv, seconds.csv, PNG
and PDF plots. Paired comparisons use equal loads and the same repetition.
Positive values in paired.csv favor Shabdiz. When applicable, post_crash.csv,
events.csv and memory.csv preserve the intervention details. Mean latency is
weighted by completed operations within a trial. Repetitions get equal weight and
sample standard deviations are omitted for a single run. Per-second
percentiles stay in the raw logs. They cannot be averaged into a pooled p99.

### Injected network delay

The receiver timestamps each complete replica consensus frame after TLS.
It schedules delivery for that timestamp plus the configured delay, keeps
reading subsequent frames, and preserves order per connection. The delay
applies once per remote message. Local votes, client writes, acknowledgments
and trial controls bypass it. This mechanism isolates delivery delay in both environments.
It does not emulate bandwidth, asymmetric paths, congestion or WAN TCP.

## Run from the command line

Follow the [installation instructions](../README.md#installation) first.
Run all commands from the repository root.

```bash
python3 scripts/local.py
```

The runner starts four replicas and a client using [local.conf](../configs/local.conf).
It creates temporary credentials, prints one JSON result, and stops the processes.
Run `make -j4 test` for the protocol, workload, and multi-process tests.
Then run `build/test_multishot --stress` for 8,400 seeded TetraBFT crash
schedules. The simulator stops one of four, two of seven or three of ten
replicas. It shuffles and duplicates frames, drops messages in flight
from crashed senders and tests both disconnect hints and timers alone.
Each survivor must execute all available batches in order and agree on
the finalized chain hash, including any empty blocks.

To isolate pipelining, run the same workload twice and change just one flag.

```bash
python3 scripts/local.py --pipeline off --in-flight 400
python3 scripts/local.py --pipeline on  --in-flight 400
```

To run Algorithm 1 alone or to test a replica crash with the catch-up extension enabled, use

```bash
python3 scripts/local.py --catch-up off
python3 scripts/local.py --catch-up on --crash 1@4
```

The second command stops replica 1 after four client seconds, including warmup.
For seven replicas, for example, `--crash 1@3 --crash 2@5` stops two replicas.
The runner can stop only replicas it started for that trial.

Choose a baseline with one of the following commands. Each flag applies to
one run and leaves the config file unchanged.

```bash
python3 scripts/local.py --protocol iths
python3 scripts/local.py --protocol forget_it
python3 scripts/local.py --protocol tetrabft
python3 scripts/local.py --protocol simple_it
python3 scripts/local.py --protocol simple_it_bracha
python3 scripts/local.py --protocol pbft_fixed
python3 scripts/local.py --protocol pbft_rotating
```

## Failure comparisons

The experiment models **crash-stop** faults with a connected surviving
quorum. For `f = floor((n-1)/3)`, the runner accepts up to `f` crashes.
All protocols keep the same membership and quorum of `n-f`. A disconnect
is a local suspicion. Each protocol still requires its own quorum evidence.

With `hints=True`, each replica broadcasts its current suspicions over the
authenticated peer connections. A proposer includes an exclusion in the
next available write batch after `n-f` distinct replicas report the same
missing ID. The batch digest covers the change. A withdrawal can cancel
a pending suspicion. Once the batch commits, the excluded ID stays out
of the proposer rotation for the rest of that run. Up to `f` IDs can be
excluded. For example, with 10 replicas and failures of 5, 6 and 7, the
eligible IDs become 1, 2, 3, 4, 8, 9 and 10. The voting threshold remains 7.
Each survivor logs the batch sequence, cumulative exclusions, eligible
count and quorum in `[LEADER_POOL]`.

The reporting threshold is a proposer-side rule for crash-stop trials.
Receivers validate the IDs and limit on exclusions, then adopt the ordered
decision even if their local reports are behind. The reports provide no
transferable proof of a crash. This policy assumes connected survivors and
honest reporting. It does not address partitions or malicious proposers.

* Shabdiz, both Simple-IT variants and TetraBFT stop speculative writes
  at a change. Empty descendants can still finalize the last write. The
  next instance starts with the committed application state and only
  eligible leaders. Peer messages carry the boundary sequence so votes
  from the previous instance cannot be reused.
* Forget-IT and IT-HS select the initial leader and recovery leaders for
  each subsequent batch from the committed list. Fixed IT-HS uses its
  first eligible replica.
* Both PBFT variants skip views belonging to excluded primaries. They
  retain the original view numbers for verifying signed certificates.
  A healthy fixed primary stays in place.

The table below describes recovery while a removal is still pending.
A change may briefly interrupt pipelining. The remaining voters must
still reach the original quorum, so throughput can fall after a failure.

Local section 2 uses four replicas and `crashes=[(12, 1)]`. GCP section 4
uses ten replicas and `crashes=[(100, 5), (120, 6), (140, 7)]`. Each
pair specifies the earliest client second and the exact target replica.
Use `crash_modes=["non_leader", "leader"]` for both trials or keep one
entry. Each starts fresh processes. The GCP runner reuses the fleet.
The order reverses on even repetitions. Each role has its own result
folder, replacement and resume identity.

* **Non-leader.** The target exits when its local state identifies another
  leader at or after the deadline. TetraBFT also checks for leadership
  of an active child slot. PBFT waits for an installed view.
* **Leader.** The target exits immediately before sending its first eligible
  proposal at or after the deadline. If it already sent that proposal, it
  waits for another opportunity. This measures losing a proposer before
  dissemination. The recorded role is local to the target.

PBFT fixed and IT-HS with `iths_rotate=False` start with primary 1.
The planner explicitly skips non-leader schedules containing 1 and
leader schedules that do not start at 1 and proceed in succession.
For a four-node non-leader trial of these modes use `crashes=[(12, 2)]`.
The planner never substitutes a replica or changes the rotation policy.

Only the failure cells build `build/bench_failure` with
`ENABLE_CRASH_INJECTION`. The target starts a monotonic timer on receipt
of its first request from client 0. This includes initial client dispatch
and network delay relative to the recorded client start. The process
logs the event and calls `std::_Exit(99)` without cleanup. No crash-time
SSH, polling of client logs or consensus messages are needed. The normal
`build/bench` excludes the checks. For a local command-line trial use
`make -j4 build/bench_failure` and add `--crash-mode leader` or
`--crash-mode non_leader` to a `scripts/local.py --crash 1@4` invocation.
The standalone command without a role retains timed kills.

Schedule distinct replicas at strictly increasing seconds. A target must
exit before the next scheduled event or, for the last event, before
`end - 1`. A missed role, unexpected exit, incorrect survivor set,
missing or out-of-order disconnect or lack of post-crash progress
invalidates the trial.

New trials record two monotonic intervals in `events.csv`.

* The target records `replica_elapsed_us` from its first client 0 request
  to its crash decision. The verifier checks that value against the
  exact scheduled window. `elapsed_s` expresses the interval in seconds
  and `delay_ms` reports the wait past the target deadline.
* Client 0 records `observed_s` when its workload socket detects the loss,
  relative to the same start as its ACK buckets. This includes detection
  delay. Logging takes place after the workload finishes.

Keep VM clocks synchronized for workload startup. `wall_elapsed_ms`
subtracts the client start timestamp from the replica timestamp for
diagnostics only. A different VM clock offset cannot move the deadline
or reorder failures. Older `legacy_wall` logs retain their original
strict checks. Rerun failed cases to collect monotonic evidence.

For a shorter local ten-replica experiment use

```python
OPTIONS.update(sizes=[10], loads=[(1, 2, 200)], start=10, end=60, duration=60,
               crashes=[(20, 5), (30, 6), (40, 7)], hints=True)
```

Run a matched control with `hints=False`. This disables
disconnect hints and ordered proposer exclusions in **every** mode. The client confirmation rule
and the protocols' own timers remain active. The equivalent CLI flag is
`--skip-failed-leaders off`. To set the delay bound use `--delta-ms`.
The experimental protocol timers have different multipliers. A common
delay bound does not give identical timeout durations. Choose a bound
that covers normal processing and network delay, document it, and leave
time for multiple recovery rounds. The client gives complete batches up
to 15 seconds to drain after the workload ends. IT-HS extends this bound
for timed views, up to 180 seconds. Drain ACKs stay outside the window.

| Mode | Response to a suspected leader | Timer without a hint |
| --- | --- | --- |
| Shabdiz | Issue an early Wish and collect a quorum before advancing | Initially about 2 seconds, increasing with confirmed view |
| IT-HS | Advance the local clock past suspected leaders while keeping view numbers and quorum evidence | 10Δ views, 2Δ before a proposal |
| PBFT | Request a signed handoff to a view with an available primary | Configured initial timeout and exponential backoff |
| Forget-IT | Trigger the current view's vote-2 and guarded echo path | Vote-2 at 3Δ and change at 4Δ |
| Simple-IT | Raise a timeout flag if still eligible, then use reliable notification | 8Δ for optimistic RBC or 5Δ for Bracha |
| TetraBFT | Request a view change for the unfinalized suffix and skip suspected retry leaders | 9Δ from slot opening to finalization |

The hints save timeout waits. They do not eliminate recovery messages.
Report these runs as **disconnect-assisted** and keep the timer-only
results separate. The delay injector covers consensus frames and suspicion reports.
TCP disconnects can reach replicas sooner than a delayed message.

The main throughput and latency plots cover the measurement window,
including outages. Dashed lines mark requested times and colored ticks
mark client 0's observed disconnects. `post_crash.csv` uses full measured
buckets ending before or at the earlier of the first target's elapsed
time and the client's observation, and starting after the last observed
disconnect. It retains zero-ACK seconds.
`post_crash_zero_seconds` counts these seconds per trial. Inspect the
per-second logs for the transition itself. These buckets do not measure
precise recovery latency. Retain failed trials and timeouts when reporting
availability. A missing result cannot be treated as a successful run.

For comparisons, keep the same loads, batch size, hardware, delays and
crash schedule. Include a healthy control, vary which IDs fail and repeat
each setting. Keep roles separate. A failed follower can still have a scheduled
turn before the exclusion commits or in a timer-only run. The role-based plots exclude older
time-only trials.

To check all nine settings with two crashes, run the optional matrix
after building. It uses seven replicas, 2 ms injected delay, 400 outstanding
writes, and failures of replicas 1 and 2 after client seconds 1 and 2.
Each setting runs once with hints and once without. The script requires
matching histories from replicas 3 through 7 and some ACKs in seconds 4–9.
It checks that every survivor installs the same exclusions with hints on
and preserves the original rotation with hints off.
Inspect zero-ACK seconds even for passing runs. Files are retained under
`results/crash-matrix-*/`. Use the longer experiments for performance claims.

```bash
make -j4 test
build/test_multishot --stress
python3 tests/crash_matrix.py
```

For the experiment checks, install pandas and Matplotlib and run the
following after building a clean checkout.

```bash
MPLBACKEND=Agg python3 tests/experiments.py
python3 tests/cloud_loopback.py
MPLBACKEND=Agg python3 tests/gcp_notebooks.py
python3 tests/verification.py
```

The cloud tests use local directories and loopback IPs with real role
processes. The notebook test interrupts and resumes all twelve GCP studies
and checks their combined plots. These tests leave billing, IAM, SSH,
firewall policy, VM dependencies, quotas and physical inter-region delay
untested.
The verification test pauses four of 16 PBFT backups near the end of a
two-client workload and checks that all 16 verify once the backups resume.

## IT-HS

The [IT-HS engine](../src/protocols/iths/ITHSBlogConsensus.h) implements Part One.
One complete write batch starts one agreement instance. The initial
leader sends a synchronized epoch. The proposer waits 2Δ even on a healthy
path. Views advance every 10Δ. With Δ = 1,000 ms, a sequential 100-write
batch already has a two-second wait. State the selected Δ and variant
when reporting these numbers. Do not generalize them to other IT-HS variants.

The adapter uses replica 1 as the first leader by default. Set
`iths_rotate=True` to rotate initial leaders by batch. Both settings
rotate on view changes. Replicas identify each instance by batch number.
If the start announcement is lost, replicas can fall back to their local
batch-ready time after 2Δ. A late announcement cannot restart an instance.
Disconnect hints accelerate the logical view clock without reducing the
quorum or changing the lock evidence requirement. These are benchmark
adaptations for crash-stop tests. Use `hints=False` for normal timed views.
The delay bound, clock synchronization and measured network delay are
distinct experimental parameters.

## PBFT

Both modes process one sequence number at a time. They use
Ed25519 signatures in addition to the shared TLS transport. For a quorum
of `q = n - floor((n-1)/3)`, the primary's signed proposal and `q-1` distinct
backup prepares form a prepared certificate. A prepared replica executes
after collecting `q` signed commits for that batch.

- **Fixed** (`pbft_fixed`, also accepted as `pbft`) starts at replica 1 and
  keeps the primary across batches until a view change.
- **Rotating** (`pbft_rotating`) runs a certified view change after every
  batch, even without failures. The next primary collects a quorum of
  signed reports and broadcasts the new view. This work counts toward
  the measured time. With hints enabled, replicas jump past suspected
  primaries when requesting the next view. Primary IDs remain fixed for
  each view number. Only a certified new view completes the handoff.

The original PBFT log can have multiple sequence numbers in flight.
These variants omit that concurrency, checkpoint and watermark management,
state transfer, and signed client results. NEW-VIEW uses the
authenticated primary connection, signed summaries and the selected
prepared certificate. Rotating primary handoffs are an experimental policy.

Both modes require a connected quorum and retained history.
After a timeout, replicas change views and carry forward the highest
prepared value in the new view's evidence, if any. The initial timeout
is 2,000 ms and backs off on repeated failures. Set `pbft_timeout_ms` in
the study options or use the CLI. For a short local failover test, run

```bash
python3 scripts/local.py --protocol pbft_fixed --pbft-timeout-ms 200 --crash 1@4
```

Keep the timeout above normal consensus and handoff times. The client
records `pbft_timeout_ms` in the trial result for both PBFT modes.

Each PBFT replica retains the latest 1,000 decisions and their commit
certificates in memory. If a peer falls further behind, the replica also
keeps up to 64 MiB of older encoded decisions. Each authenticated peer's
status or fetch request identifies its next needed sequence. Once every
peer advances past a decision, the replica frees that extra copy. A
silent peer can keep the buffer full. The oldest entries are evicted
first, so a gap beyond all peers' retained history still requires a
new run. There is no recovery from disk.

For a known gap the replica first asks one peer, then broadcasts a retry
after 250 ms if needed. Each verified decision immediately unlocks the
next fetch. The client's final write count also triggers retrieval if
peers have stopped advertising progress. Execution still requires a
valid commit certificate for the exact sequence and batch. At shutdown,
`recovered_decisions` counts decisions accepted by the receiver. On the
serving side, `replay_hits` counts replies from the extra buffer,
`replay_evictions` counts removals due to its size limit, and
`fetch_misses` counts requests for decisions already discarded.

## Forget-IT

The [Forget-IT](https://eprint.iacr.org/2026/355) engine runs one agreement
instance per batch. If the first leader never proposes, a complete local
batch lets a follower start the instance and its timers. Recovery preserves
prior votes and guards. Each subsequent failed leader still requires
the native echo certificates. The adapter retains 64 recent instances so
a lagging replica can ask peers that have already decided to participate
in the remaining view changes. A vote-1 quorum counts distinct senders
for the same value. Only one vote-2 per sender is accepted in a view.
The first view can refer to previously sent or received data on each
ordered connection. The adapter does not provide the paper's durable
state and repeated active broadcasts across process restarts.

The paper uses a minimum wait of 4Δ in its liveness argument. An early
disconnect can accelerate both vote-2 and the change trigger here. Treat
this as a benchmark variant. Use the timer-only setting to measure the
original timer rules. The paper's timing proof does not automatically
extend to the accelerated variant.

## TetraBFT and Simple-IT

Both multi-shot protocols support crash recovery. They rotate normal-path
leaders in replica ID order and allow overlapping rounds.

- **TetraBFT** uses one digest vote per hash-linked block. Voting allows
  the next leader to propose. Voting for the child requires a notarized
  parent. Four consecutive notarizations finalize the oldest block. When
  a real batch still needs descendants and another batch is unavailable,
  leaders can propose up to three empty descendants. They count toward
  `proposals` only. They never execute writes or generate client ACKs.

  Recovery adapts the suffix procedure in [Section 6.2, Algorithms 2
  and 3](https://arxiv.org/pdf/2405.02615#page=19). The first timer starts
  when the replica starts after network setup. A parent proposal opens the next slot. Its 9Δ timer
  runs until finalization, including time spent notarized. An expired
  timer or an enabled disconnect hint triggers a request starting at
  the oldest unfinalized slot. Idle replicas do not initiate changes
  solely to finalize empty drain blocks.

  Replicas relay a request after `f+1` distinct senders and install a
  change after `n-f` for the **same starting slot and view**. This can
  undo three notarizations and invalidate the current proposal and a
  speculative child. Replicas retain prior vote history, clear superseded
  timers and votes, and send combined suggest/proof evidence per affected
  slot. The retry leader checks Rule 1 and voters check Rule 3. A leader
  also votes. The driver prioritizes the oldest pending recovery and
  broadcasts a combined report with the last vote-1 block to all peers. Each
  replacement must extend its rebuilt parent and preserve client batch
  order. Untouched new slots start in view zero. Finalized writes never
  roll back or execute again.

  The benchmark uses one coordinator per positive retry view, replica
  `1 + (view % n)`, across that suffix. This lets four replicas retry
  four blocks even with a leader down. Each request carries the local
  end slot so peers can cover proposals seen during the change. A
  replica can also help a lagging peer with up to four recently finalized
  slots, only for their exact decided values. These replies are separate
  from the five open positions in the local pipeline.

  New trials record `recovery=suffix_view_change`. The analysis
  rejects earlier recovery implementations.
  Rerun failure experiments before reporting suffix recovery. Crash-stop
  tests check progress and agreement under the tested schedules. They
  do not establish Byzantine safety or liveness.
- **Simple-IT** uses non-speculative reliable broadcast. `simple_it` selects
  optimistic broadcast and `simple_it_bracha` selects Bracha broadcast.
  The proposal identifies its parent by round. Votes carry a digest and
  COMMIT identifies only the round. Once a replica delivers a proposal
  with a safe parent and sends COMMIT, it can start the next round. A
  decided child delivers the safe prefix in order. Following
  [Figures 2 and 4](https://arxiv.org/abs/2606.14404), a replica cannot
  both time out and vote to commit in a round. Reliable notification
  requires `n-f` timeout votes or `f+1` accepts to send an accept and
  `2f+1` accepts to disable the round. An intervening round can be
  skipped only after it is disabled. A first direct proposal determines
  the one ECHO. Delivery follows the digest with sufficient evidence,
  even if it differs from the first proposal. Replicas fetch missing
  bytes for that digest and verify them before committing. Both RBC
  variants use `2f+1` READY messages for fallback delivery, distinct
  from the `n-f` COMMIT threshold. An empty child may finish a pending parent
  without adding client writes. To avoid idle traffic, this benchmark
  normally waits for a complete batch before proposing and suppresses
  idle timeouts. The paper proposes an empty value on entry when idle.

Both retain recent rounds for late messages and limit lookahead to 64
rounds. All protocols share the same individual client requests and
configurable replica input window. With the previous two-batch limit,
TetraBFT could need empty descendants even under high client concurrency.
The notebook default of 14 allows a chain of four data blocks to form while
additional batches wait for proposal. Empty descendants still permit
progress when clients supply too few writes to fill the chain.

## Configure a trial

All processes read **the same file**, including comments and whitespace.
Connections fail at startup if the file contents differ.

| Setting | Meaning |
| --- | --- |
| `protocol shabdiz` | Choose `shabdiz`, `iths`, `forget_it`, `tetrabft`, `simple_it`, `simple_it_bracha`, `pbft_fixed` or `pbft_rotating`. |
| `pbft_timeout_ms 2000` | Initial PBFT view timeout in milliseconds, from 1 to 600,000. |
| `skip_failed_leaders on` | Use disconnect hints for recovery and ordered exclusion from future leadership. Set `off` for the timer-only control. |
| `delta_ms 1000` | Delay bound Δ in milliseconds for IT-HS, Forget-IT, TetraBFT and Simple-IT, from 1 to 600,000. This setting does not inject delay. |
| `iths_rotate off` | Rotate the first leader for each IT-HS instance when enabled. |
| `workload_seed 1` | Unsigned 32-bit seed. Experiment plans use the repetition number, starting at 1. |
| `communication_counters off` | Enable per-replica consensus frame totals with `on`. Disabled by default. |
| `read_percent 0` | Integer read percentage from 0 to 100. Replicas reply immediately. Clients count f + 1 distinct replies. |
| `cooldown_seconds 0` | Continue traffic after the measurement interval. |
| `client_lead_seconds 0` | Scheduled lead time after readiness. Multiple generators require a positive value. |
| `extra_client 10.0.0.9 12100` | Auxiliary generator listening address. Each generator gets an equal share of the worker threads. |
| `pipeline on` | Shabdiz can propose on a prepared parent. With `off` the leader waits for local parent commit. Only Shabdiz uses this setting. |
| `shabdiz_diagnostics off` | Enable delay traces and periodic recovery samples with `on` for Shabdiz debugging only. Defaults to `off` in both pipeline modes. |
| `catch_up on` | Enable the paper’s Algorithm 2 for Shabdiz (default). Set `off` for Algorithm 1 alone. Independent of pipelining. |
| `replica_delay_us 0` | Added one-way consensus delivery delay in whole microseconds, from 0 to 1,000,000. Omit for normal delivery. |
| `batch_size 100` | Eligible writes per proposal. The serialized batch including its header must fit in 90,000 bytes. |
| `input_window_batches 8` | Maximum active write batches per replica, from 1 to 1,000,000. Both run notebooks explicitly set 14. Use `--input-window-batches 2` with `scripts/local.py` to reproduce the earlier limit. |
| `in_flight 400` | Total window split equally across client processes. Use at least one batch, up to 1,000,000 writes. |
| `client_threads 2` | Worker count, from 1 to 256. The total window must divide evenly across these workers. |
| `warmup_seconds 2` | Time to run before counting ACKs. Zero skips warmup. |
| `seconds 10` | Measurement duration after warmup. |
| `replica 1 127.0.0.1 9101 12000` | Replica ID, IPv4 address, consensus port and client port. |

Use consecutive replica IDs from 1, in order. Shabdiz, IT-HS, TetraBFT, Simple-IT and PBFT accept 4 to 256 replicas.
Forget-IT requires `n = 3f + 1`, for example 4, 7, 16, 31, or 49.
Add or remove replica lines to change the size. Each IP and port pair must be
unique. If omitted, the client port is 12000 + ID − 1. The client needs no
listening address.

## Shabdiz recovery

Section 9 describes Algorithm 2 as an extension to Algorithm 1. With
`catch_up on`, replicas broadcast `Committed` after a decision and periodically
repeat the latest report. Reports from `f+1` distinct replicas can establish
a common ancestor. With `catch_up off`, the engine neither sends nor counts
these reports. A replica that missed a commit quorum can commit the chain
through a later quorum. Both settings keep the slow path, view changes,
missing-block requests and retries. Retrieval is limited to the last 100
committed blocks held in memory. There is no persistent archive or safe
restart from an empty process in the same trial.

A replica tracks missing blocks by hash across view changes. Before sending
requests it checks which blocks are still needed. A buffered proposal from
the scheduled leader can supply a requested block after normal payload and
digest validation. The proposal itself stays buffered until its view.
Parent validation and the voting and decision thresholds are unchanged.
Each unresolved request goes to all connected peers, with retries on the
existing one-second timer while a retained dependency still needs it.

For `n = 3f + 1`, Shabdiz targets up to `f` replica crashes with the
client running and the surviving quorum connected. The voter set stays fixed.
For other supported sizes the threshold is `n - floor((n-1)/3)`. A replica
can suspect a disconnected leader and send an early `Wish`. Skipping
that leader still needs a quorum of wishes. The local failure signal never changes a vote threshold.

The view timer runs even when a replica lacks a complete batch. It starts
at two seconds and grows with the confirmed view. As in section 10.2, on
expiry a replica requests the next timer view, repeats its highest wish,
amplifies at `f+1`, and confirms at `2f+1` for `n = 3f+1`. Early advancement
can put the current view one ahead of the timer view. Only a full batch can
produce a data proposal. An idle timeout never inserts a dummy write.

Each recipient counts distinct senders per view, phase and block in
Algorithm 1, lines 35 and 39. A duplicate for the same block adds no
weight. An equivocating sender can appear once in each conflicting
block's separate count. Correct replicas still vote at most once per
phase. The application verifies the batch sequence and each sender’s write
position against the parent, including during chain recovery.

### Recovery traffic

All protocols use the same client metrics during measurement. Standard
local and GCP runs skip Shabdiz view timing, delay traces and periodic
recovery logging. Dedicated memory and collection runs still record their
experiment events.

Each Shabdiz replica writes one cumulative `[SHABDIZ_RECOVERY]` summary
at clean shutdown (`event=final`, `diagnostics=0` by default). Totals
include warmup and drain. Killed replicas have no final summary.
In a GCP repeat directory, read the totals with

```bash
grep -hF '[SHABDIZ_RECOVERY]' [0-9]*.log | grep 'event=final'
```

For a separate debugging run, set `shabdiz_diagnostics on` in the run
configuration or use `python3 scripts/local.py --protocol shabdiz --shabdiz-diagnostics on`.
This adds recovery samples on the retry timer and enables the delay traces
below. Keep these runs (`diagnostics=1`) separate from performance comparisons.
Use differences between `event=sample` records to locate bursts and align
`unix_ms` with the client clock.

| Fields | Meaning |
|---|---|
| `get_block_tx`, `retries`, `get_block_rx` | Broadcasts issued, the subset that are retries, and individual requests received. Each broadcast counts once regardless of fan-out. |
| `suppressed`, `cancelled` | Repeat requests avoided on view changes and queued requests or retries cancelled before dispatch. |
| `buffered_hits`, `pending` | Blocks obtained from buffered proposals and the current number of unresolved hashes. |
| `block_data_tx`, `block_data_rx` | Individual block replies issued and received. |
| `used`, `ignored`, `invalid` | Received replies accepted for a missing block, no longer requested or unsolicited, and requested but failing block validation. These sum to `block_data_rx`. |
| `payload_bytes_tx`, `payload_bytes_rx` | Serialized block data in replies, excluding message metadata, framing and TLS. |

### Diagnosing delayed Shabdiz views

With diagnostics enabled, Shabdiz writes `[SHABDIZ_DELAY]` lines to the
existing replica logs. From the repeat directory, collect them with

```bash
grep -hF '[SHABDIZ_DELAY]' [0-9]*.log > shabdiz-delays.txt
```

Group records by `view` and `leader`, then compare replicas. Use `unix_ms`
and `client_start_ms` from `client.json` to locate the measurement interval.
Startup, idle time and draining can also produce long waits. Durations use
each replica's monotonic clock, rounded down to milliseconds. A value of
`-1` means pending or unavailable. The trace retains eight recent views,
so older blocks applied during catch-up may have no timing record.

- `event=waiting` samples an undecided view once on the existing timer
  after 50 ms, once voting or execution has begun.
- `event=proposal` records a leader taking over 50 ms from view entry or
  the previous view's local Prepare vote to proposal. `input_ms` spans
  the first unsuccessful input lookup to success or the snapshot. An
  immediate success takes zero wait. `last_miss=batch` means no batch was
  returned within the input window. It can include unavailable parent data.
- `event=commit` records over 50 ms from view entry to decision, between
  decisions (`commit_gap_ms`), or in local application (`apply_ms`).
  `vote_ms` runs from view entry to sending Prepare, `prepare_ms` from
  sending Prepare to sending Commit, and `commit_ms` from sending Commit
  to decision. The `prev_` fields refer to the preceding view number,
  which may differ from the parent after a view change.
- `prepare_quorum_ms` and `commit_quorum_ms` measure from the local vote
  to the matching distinct-sender quorum, with zero for an earlier quorum.
  Progress can occur without both local quorums, including via catch-up.
  The `*_by` fields identify the local callback that advanced each phase.
  For example, `proposed_by=retry` means the periodic retry produced the
  proposal. It does not establish why progress stalled.
- `queued_frames` and `queued_bytes` include pending replica writes and
  writes in progress at logging time, including any just-broadcast frames.
  `max_peer` identifies the largest queue by bytes, or zero if empty.

## Run on GCP

In [RunGCP.ipynb](../RunGCP.ipynb), check `CLOUD` and `EXECUTE` in the
selected cell. Use `EXECUTE=False` for an offline preview.
`EXECUTE=True` creates billable resources. The defaults use research-488322,
the tsm-sc-family image, tejas, default network,
e2-standard-2 replica VMs, e2-standard-8 client VMs and 20 GB balanced disks.
The controller uses up to 48 workers for provisioning, staging and cleanup.
With 49 replicas and four clients, the fleet requests 130 vCPUs.
Check CPU and disk quota, SSH access and image availability first.

The controller needs gcloud authentication, a synchronized clock, Git
and OpenSSL. Internal connections need TCP 9100 for replica/control,
12000 for requests, and 12100 between load generators. Restrict these
ports to the VPC participants. Use `iap=True` for IAP SSH transport.

Set `CLOUD["repo_dir"]` to the absolute path of the Shabdiz Git checkout
on your image, by default `/home/tejas/shabdiz`. The SSH user needs write
access. Use the `main` branch and leave `build/gcp/` absent or empty on the
image. For a preinstalled toolchain including Git, set `install_deps=False`.
The default installation assumes apt and passwordless sudo. If another
process holds a package lock, the VM retries the blocked apt step every
five seconds, with up to five minutes of waiting across update and install.
Other errors stop provisioning immediately.

The controller saves `main.bundle`, `source.tar.gz`, the revision and the
source hash before provisioning. Each VM checks clock synchronization,
fast-forwards its checkout from the bundle, and verifies the revision.
The runner stops on conflicting edits, modified benchmark sources, or a
divergent branch. Inspect the VM's `.build.log` in the study's `_run/` folder.

Each VM rebuilds once with `make -B` so that objects baked into the image
cannot affect results. It runs `build/bench` from the checkout root and
reuses `build/gcp/` for the current configuration, role keys and notebook
supervisor. The supervisor removes the keys after each trial. Logs and
results remain on the controller.

Each session creates a dedicated fleet. The runner reuses matching roles,
retires surplus VMs when shrinking, and replaces roles that change zones.
It never adopts existing VMs by prefix. It checks the session label before
deleting its instances at exit. A hard kernel shutdown or API failure can
leave chargeable VMs running. Inspect `_run/fleet.json` and list the recorded
label with `gcloud compute instances list --project PROJECT --filter="labels.shabdiz-run=RUN_ID"`.
The runner leaves VPC firewall rules unchanged. Your local checkout stays
untouched. You can edit the notebook settings and supervisor before launch.

### Manual deployment

Use one VM per replica and one for the client. Build the same revision on
each VM using the [build instructions](../README.md#installation). The process
listens on the configured **internal** IP. Allow the consensus port (9100
in the example) between the VMs, including the client for control messages.
The separate client port (12000) accepts the plain TCP request
format. Restrict it to the client VM on the private network.

1. On your workstation, copy [gcp.conf](../configs/gcp.conf) to
   `configs/cluster.conf`. Replace the sample IPs with the internal IPs of
   your replicas, then generate keys once. The example measures seconds 90
   through 150.

   ```bash
   cp configs/gcp.conf configs/cluster.conf
   # Edit configs/cluster.conf before generating keys.
   python3 scripts/keys.py configs/cluster.conf
   ```

2. Distribute the same config to every VM and copy **only** `keys/ID/` to
   its owner. ID 0 belongs to the client.
   Each folder contains its private key, its certificate and a bundle of
   public certificates for the cluster. Each replica also gets its own
   `pbft-key.pem` and the ordered roster `pbft-public.pem`. Older TLS-only
   folders need a fresh key set for PBFT. The local runner creates keys
   automatically. For manual PBFT trials, use fresh keys or add a unique
   trial comment to the shared config to distinguish signed votes across
   runs. Generate new keys whenever the membership changes.

   For example, from your workstation, set the VM name and zone and run the
   following for each ID, including 0. This assumes a checkout at `~/shabdiz`.

   ```bash
   VM=replica-1
   ID=1
   ZONE=us-central1-c
   gcloud compute ssh "$VM" --zone "$ZONE" --command 'mkdir -p ~/shabdiz/keys'
   gcloud compute scp --zone "$ZONE" configs/cluster.conf "$VM:shabdiz/configs/"
   gcloud compute scp --zone "$ZONE" --recurse "keys/$ID" "$VM:shabdiz/keys/"
   ```

3. From the repository root on each replica VM, launch its own ID. Start
   the client within three minutes. Each process exits after one trial.

   ```bash
   # Replica 1. Substitute the matching ID on each other replica.
   ./build/bench configs/cluster.conf 1

   # On the client VM
   ./build/bench configs/cluster.conf client > trial.json
   ```

For a different key location, pass the root directory as the last argument,
for example `./build/bench configs/cluster.conf 2 /opt/bench-keys`. Replica 2
then reads `/opt/bench-keys/2/`. Each pair uses a persistent mutually
authenticated TLS 1.3 connection for consensus or experiment control. The lower ID initiates it. A single
client can start with a quorum after a two-second grace period. Multi-client
runs require all replicas at startup.

## Read the results

[The generator](../src/workload/YCSB.h) draws `user1` through `user1000000`
with probability proportional to rank raised to −0.99. It builds the
cumulative distribution once per client process before the workload clock
starts. The upper 32 bits of the `mt19937_64` seed hold `workload_seed`
and the lower 32 bits hold the zero-based client index. Each request
consumes a key draw, a read/write draw and a candidate 31-bit value, even
for reads. Given the same client layout and repetition, each protocol gets
the same per-client payload stream. Run lengths and timestamps can differ.
The client report and `trials.csv` record `workload_seed`, `zipfian_n` and
`zipfian_alpha`. Use `make build/test_ycsb && build/test_ycsb` to check
the distribution and reproducibility on one million writes.

The benchmark follows the connection, submission and confirmation behavior
of the libhotstuff example [client](https://github.com/hot-stuff/libhotstuff/blob/34aa50796f201aaab91c4db5aae9d3b7aceddb5c/examples/hotstuff_client.cpp)
and [server](https://github.com/hot-stuff/libhotstuff/blob/34aa50796f201aaab91c4db5aae9d3b7aceddb5c/examples/hotstuff_app.cpp).
It keeps Shabdiz's YCSB generator, request IDs and wire format. The workload
uses a separate TCP connection from the authenticated control channel.

Each [client process](../src/client/worker.cpp) opens one persistent connection
to each available replica before the workload starts. All its YCSB threads
share those connections and a single outstanding-request window. The tuple
`(2, 2, 100)` gives each of two clients 200 slots. With `(4, 2, 50)` each of
four clients has 100 slots. Both layouts allow 400 outstanding requests,
but the latter doubles the number of client processes and connections.
`in_flight_per_thread` is the nominal contribution to the shared window.
`max_async_per_client` is the enforced per-process limit.

1. Each worker generates one operation at a time. The client enqueues the
   same length-prefixed `requestId|transaction` frame for all replicas.
   Each client process uses four [I/O threads](../src/client/Delivery.h)
   to send asynchronously to disjoint sets of replicas. Each `send()` carries
   bytes from a single request, even when multiple requests are queued.
   Each socket advances in order, resuming partial writes at the first
   unsent byte.
   The shared queue holds at most 256 frames or one client window,
   whichever is smaller. Queued requests already occupy window slots.
   With `k` workers across the fleet, worker `i` numbers writes
   `i, i+k, i+2k, ...`. Reads consume request IDs but no write IDs.
2. Replicas queue pending writes in local arrival order. A leader selects
   the first eligible writes up to `batch_size`. A single sender can fill
   the batch. The proposal includes the batch sequence, the starting count
   for each sender and the ordered writes. Replicas check per-sender order,
   reject replays and apply the decided order to their key/value maps.
   A pipelined leader skips writes already on its chosen parent chain.
   Speculation leaves the queue intact, so a different branch can reuse
   abandoned writes. Only execution removes writes from the pool.
3. Every replica sends the 64-bit request ID back on the issuing
   connection after executing the write. A separate response thread
   handles socket writes. Multiple ready IDs may share one socket write.
   A replica that executed a proposal before receiving the corresponding
   request checks the payload before replying to that request.
4. The client [counts one completion](../src/client/Confirmations.h)
   and releases one slot after `f + 1` distinct replicas reply to that ID,
   where `f = floor((n - 1) / 3)` uses the original membership. The
   connection identifies the replica. Duplicate and late replies are
   ignored. A crash leaves the threshold unchanged. At 16 replicas the
   client needs 6 replies, including when replica 1 is down.

Each client logs one `[CLIENT_DELIVERY]` line at shutdown. These counters
cover warmup through drain. `frames` counts complete request copies sent
across all sockets. `send_calls` includes retries and partial writes, so
it can exceed `frames`. `would_block` counts socket backpressure events and
`queue_waits` counts enqueue attempts that found the shared queue full.
Divide `cpu_seconds` by `wall_seconds` to estimate CPU cores used by that
client process. Compare these values across clients alongside the measured
throughput and latency. Keep results from different transport revisions
separate when comparing protocols.

Synthetic reads bypass consensus and value lookup. Each replica replies
on receipt and the client uses the same confirmation threshold. These
measurements exclude the cost of linearizable reads.

The coordinator synchronizes start times. At the end each client flushes
queued frames to surviving replicas. The coordinator waits for confirmations
for all reads and complete write batches across the fleet. Only the final
`total_writes % batch_size` writes remain unconfirmed. The end-of-run check
still verifies counts and matching execution histories across survivors.

- The plan and report record `client_delivery=broadcast_f_plus_one`.
  The report and `trials.csv` include `confirmations_required` and
  `max_async_per_client`. In version 12, `acked_ops` counts confirmed
  operations once each during the measurement window. `throughput_ops_sec`
  divides this count by the window duration. Latency starts after
  serialization, immediately before queue admission, and includes time
  queued for delivery until the threshold reply. Per-second `[CLIENT_SEC]`
  logs report latency percentiles. The aggregate uses unrounded samples.
- `real_proposals` counts proposals carrying a write batch and
  `empty_proposals` counts those without one. Their sum is `proposals`.
  `pipeline_utilization_pct` and `empty_proposal_pct` give their respective
  shares of all proposals. Both are null if no proposals were sent, as in
  an all-read run. Utilization describes the fraction of proposals with
  writes. It does not measure time spent busy or simultaneous proposals.
  The counts include retries, warmup and drain, and cover only replicas
  that returned a final report. Changing the analysis window leaves
  them unchanged. See `client.json` and `trials.csv` for each trial and
  `summary.csv` for means and sample deviations over repetitions.
  In the GCP load, size, delay and read-fraction postprocessing cells, set
  `PLOT_UTILIZATION=True` to graph the percentage of proposals with writes.
- `early_proposal_pct` covers the whole trial, including warmup and drain.
  It counts Shabdiz fast proposals sent before the leader committed the
  parent locally. The other protocols report null for `pipeline` and `catch_up`.
  The notebook leaves their early-proposal percentage blank.
- `client_frames_per_replica` counts individual requests sent during the run.
  Every verified replica must receive that many frames. The total equals
  `executed_ops + reads_acked_total + partial_ops`. Committed writes equal
  `executed_batches × batch_size`.
  Every verified replica must report the same digest of its ordered execution history.
  The supervisor waits for complete batches and reports the uncommitted tail
  as `partial_ops`. It never adds padding requests.

Check `catch_up` and `verified_replicas` in each trial. The client checks
the ordered execution digest and counts of responding replicas, requires
at least the original quorum, and rejects conflicting results. After the
workload drains, the client keeps peers available for recovery until all
connected participants report or 30 seconds elapse. This wait is outside
the measurement window. At the deadline the client logs missing replica IDs
and can report a matching quorum. The notebook still requires every expected
survivor and rejects incomplete trials. Check `client.log` and each missing
replica's numbered log for unfinished batches or open client streams.
Proposal statistics cover the verified replicas.

The failure tests cover replica crashes in the in-memory write benchmark.
The workload client must stay up. Client confirmations are measurement events
and provide no Byzantine client finality guarantee. The tests do not certify
arbitrary Byzantine behavior, unbounded partitions or process restarts.
Earlier versions of this repository sent whole binary batches
from the client. Keep those results separate from individual-request runs.

## Code map

[main.cpp](../src/main.cpp) starts the configured role. A replica passes its
configuration to [factory.cpp](../src/protocols/factory.cpp), which selects an
implementation of [Protocol](../src/protocols/protocol.h). Each protocol owns
its consensus rules, message handling and recovery logic.

| Protocol directory | Contents |
| --- | --- |
| [shabdiz](../src/protocols/shabdiz) | Chained agreement, view timers, catch-up and collection experiments. |
| [forget_it](../src/protocols/forget_it) | Agreement instances, guarded view changes and value references. |
| [iths](../src/protocols/iths) | IT-HS Part One engine and instance scheduling. |
| [pbft](../src/protocols/pbft) | Fixed and rotating primaries, signed certificates, keys and wire format. |
| [simple_it](../src/protocols/simple_it) | Optimistic and Bracha broadcast, round progression and reliable notification. |
| [tetrabft](../src/protocols/tetrabft) | Block voting, suffix recovery and evidence rules. |

Simple-IT and TetraBFT share [DigestVotes.h](../src/protocols/DigestVotes.h)
to count distinct votes per digest. The remaining infrastructure is shared
across all protocols.

| Directory | Responsibility |
| --- | --- |
| [client](../src/client) | Coordinate load generators, send individual requests, track ACKs and verify trials. |
| [replica](../src/replica) | Accept client connections, select batches and apply ordered decisions. |
| [workload](../src/workload) | Generate transactions, group and validate requests, apply batches and return ACKs. |
| [transport](../src/transport) | Maintain TLS connections, encode frames and schedule delayed deliveries. |
| [scripts](../scripts) | Optional command-line and Python tools for experiments and figures. |
| [tests](../tests) | Exercise protocol rules, crash recovery, workloads and experiment orchestration. |

See [NOTICE](../NOTICE) for source credits and [LICENSE-APACHE.txt](../LICENSE-APACHE.txt) for license terms.
