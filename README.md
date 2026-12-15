# Shabdiz

A standalone C++20 benchmark for Shabdiz, Forget-IT, TetraBFT, Simple-IT and PBFT.
They share a transport, client, write workload and measurements. One binary
runs either a replica or the client. There is no Stellar Core build step.

## Benchmark scope

Use these labels when comparing implementations. The benchmark measures
client acknowledgments for individual writes in a common replicated log.
The protocol paths and their limitations are described below.

| Series | Protocol reference | Scope of this implementation |
| --- | --- | --- |
| Shabdiz on / off | Algorithms 1 and 2, §10.2 | On allows proposing over the prepared parent. Off gates the fast proposal on local parent commit, while retaining early view advancement. Catch-up reports are independently configurable. |
| Forget-IT | [Algorithm 1](https://eprint.iacr.org/2026/355) | Repeated agreement instances with rotating initial leaders, ordered connections and in-memory retention. |
| TetraBFT | [§§3.2 and 6.2](https://arxiv.org/pdf/2405.02615) | Multi-shot path with bounded suffix recovery, one coordinator per retry view and combined evidence. |
| Simple-IT (Opt-RBC / Bracha) | [Figures 2 and 4](https://arxiv.org/abs/2606.14404) and [Opt-RBC Figure 1](https://arxiv.org/pdf/2505.02761#page=4) | Non-speculative, input-driven, with digest broadcasts and proposal retrieval. |
| PBFT fixed / rotating | [Castro and Liskov, §§4–5](https://pdos.csail.mit.edu/archive/6.824-2007/papers/castro-practicalbft.pdf) | Signed, one active slot. Fixed retains the primary. Rotating adds a scheduled certified handoff after every batch. |

Use `n = 3f + 1` across protocols. The target failure model is crash-stop
with a live client, connected survivors and gaps within retained history.
All protocols use authenticated TLS channels. Hashes, compact value
references, a single ACK source per worker, and the two-group input window
are implementation choices. These trials cannot establish information-
theoretic security, Byzantine client guarantees or restart safety.

Version 8 applies the same strict, single-pass batch validator to staged
client groups and remote values in all modes. Protocols can still perform
different numbers of validations and cache lookups. The trial JSON and
`trials.csv` include `benchmark_version`. Re-run all modes together after
updating. Keep earlier measurements separate. Notebook replay checks for
mixed versions and marks unversioned results as legacy.

## Run the local notebook

Open [RunLocal.ipynb](RunLocal.ipynb) in Jupyter. Edit the settings at the
top of either experiment cell, then **run that cell**. It builds the
benchmark, starts the replicas and client, and saves results. Use a Python 3
kernel with pandas and Matplotlib and install the system packages listed
below. A standalone notebook fetches a pinned revision of this repository
on first use. In a checkout it builds the current source.

The first cell compares Shabdiz off, Shabdiz on, Forget-IT, TetraBFT,
Simple-IT and both PBFT variants at 200 and 400 outstanding writes on four
replicas. The order rotates over three repeats, for 42 trials. In either cell, use the
`INCLUDE_*` flags to select baselines. Set `INCLUDE_SIMPLE_IT_BRACHA = True`
to add Simple-IT with Bracha reliable broadcast. Set `INCLUDE_FORGET_IT`,
`INCLUDE_TETRABFT`, `INCLUDE_SIMPLE_IT`, `INCLUDE_PBFT_FIXED` or
`INCLUDE_PBFT_ROTATING` to `False` to omit a baseline.
The short defaults use one second of warmup and three seconds of measurement.
For the research fork's 60-second local trial, set `WARMUP_SECONDS = 10`
and `MEASURE_SECONDS = 50`.

Set `CATCH_UP = False` to run Algorithm 1 without the optional reports.
In either cell, set `CRASHES = ["1@2"]` to stop replica 1 after two client
seconds in every selected mode. The local runner checks the exact set of
survivors and their execution histories. A healthy run expects all replicas.
See [failure comparisons](#failure-comparisons) for longer experiments.

Each `results/local-*/` folder contains trial configs, per-second client logs,
`trials.csv`, `summary.csv`, `comparison.csv`, and separate throughput and
latency figures in PNG and PDF. Set `REPLAY` to a folder to regenerate the
analysis. Comparisons use matched repetitions and report the percent change
in the mean of A relative to B and how often A had higher throughput.

## Vary the delay between replicas

Run the second code cell in [RunLocal.ipynb](RunLocal.ipynb) independently.
It tests the same seven modes by default, with four replicas,
two client workers, up to 400 outstanding individual writes, and batches
of 100. Algorithm 2 is on in both cells. The default sweep adds 0, 0.5, 1, 5, 10 and
25 ms one way, with one second of warmup and three seconds of measurement
per trial. Three repetitions give 126 trials. The starting protocol rotates
and the sweep reverses direction on alternating repetitions.
For a one-batch control at 10 ms, use `LOADS = [100]` and `DELAYS_MS = [10]`.

The receiver timestamps each complete replica consensus frame after TLS.
It schedules delivery for that timestamp plus the configured delay, keeps
reading subsequent frames, and preserves order per connection. The delay
applies once per remote message. Local votes, client writes, acknowledgments
and trial controls bypass it. This local experiment isolates delivery delay.
It does not emulate bandwidth, asymmetric paths, congestion or WAN TCP.

Each `results/delay-*/` directory holds raw trials, logs, configs, per-mode
means and sample standard deviations, matched comparisons, an overview and plots. Set
`REPLAY` to that folder to regenerate the analysis. Compare Shabdiz on
with Shabdiz off to isolate pipelining. Comparisons with the other protocols
also include implementation differences. The recorded
`mean_injected_us` is the average time a delayed frame spent waiting for
delivery, including timer scheduling overhead. It excludes socket transit
and is zero on the direct path. Delay and early-proposal diagnostics cover
the full trial, while throughput and ACK latency cover the measurement window.

## Run from the command line

On Ubuntu or Debian with a C++20 compiler and OpenSSL 3, run

```bash
sudo apt install build-essential git libasio-dev libssl-dev openssl python3
git clone https://github.com/tejas-shivanand-mane/shabdiz.git
cd shabdiz
make -j4
python3 scripts/local.py
```

The runner starts four replicas and a client using [local.conf](configs/local.conf).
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
All protocols keep the same membership and quorum of `n-f`. The supervisor
kills processes at the requested client seconds. It gives the replicas no
advance notice of whom it will kill. Dropping a connection to a peer is a
local suspicion. Each protocol still requires its own quorum evidence.

Both notebook cells support these settings. For example, use ten replicas,
400 outstanding writes, ten seconds of warmup, and 50 measured seconds with

```python
CRASHES = ["1@20", "2@30", "3@40"]
SKIP_FAILED_LEADERS = True
DELTA_MS = 1000
PBFT_TIMEOUT_MS = 2000
```

Run a matched control with `SKIP_FAILED_LEADERS = False`. This disables
disconnect hints to consensus in **every** mode. It keeps client ACK failover
and the protocols' own timers. The equivalent CLI flag is
`--skip-failed-leaders off`. To set the delay bound use `--delta-ms`.
The experimental protocol timers have different multipliers. A common
delay bound does not give identical timeout durations. Choose a bound
that covers normal processing and network delay, document it, and leave
time for multiple recovery rounds. The client gives complete batches up
to 15 seconds to drain after the workload ends.

| Mode | Response to a suspected leader | Timer without a hint |
| --- | --- | --- |
| Shabdiz | Issue an early Wish and collect a quorum before advancing | Initially about 2 seconds, increasing with confirmed view |
| PBFT | Request a signed handoff to a view with an available primary | Configured initial timeout and exponential backoff |
| Forget-IT | Trigger the current view's vote-2 and guarded echo path | Vote-2 at 3Δ and change at 4Δ |
| Simple-IT | Raise a timeout flag if still eligible, then use reliable notification | 8Δ for optimistic RBC or 5Δ for Bracha |
| TetraBFT | Request a view change for the unfinalized suffix and skip suspected retry leaders | 9Δ from slot opening to finalization |

The hints save timeout waits. They do not eliminate recovery messages.
Report these runs as **disconnect-assisted** and keep the timer-only
results separate. The local delay injector delays consensus frames only.
TCP disconnects can reach replicas sooner than a delayed message.

The main throughput and latency plots cover the measurement window,
including outages. `post_crash.csv` reports throughput separately after
the last scheduled kill. It excludes the one-second bucket immediately
after that boundary because the supervisor acts on the client's completed
second. It excludes warmup and includes subsequent seconds with zero ACKs.
`post_crash_zero_seconds` counts these seconds per trial. Inspect the
per-second logs for the transition itself. These buckets do not measure
precise recovery latency. Retain failed trials and timeouts when reporting
availability. A missing result cannot be treated as a successful run.

For comparisons, keep the same loads, batch size, hardware, delays and
crash schedule. Include a healthy control, vary which IDs fail and repeat
each setting. Replica 1 is also the initial ACK source. A scheduled ID
may be a leader in one protocol and a follower in another. Separate
targeted leader failures from fixed-ID experiments in the analysis.

To check all eight settings with two crashes, run the optional matrix
after building. It uses seven replicas, 2 ms injected delay, 400 outstanding
writes, and failures of replicas 1 and 2 after client seconds 1 and 2.
Each setting runs once with hints and once without. The script requires
matching histories from replicas 3 through 7 and some ACKs in seconds 4–9.
Inspect zero-ACK seconds even for passing runs. Files are retained under
`results/crash-matrix-*/`. Use the longer experiments for performance claims.

```bash
make -j4 test
build/test_multishot --stress
python3 tests/crash_matrix.py
```

## PBFT

Both modes process one sequence number at a time. They use the fork's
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
state transfer, and the original client reply quorum. NEW-VIEW uses the
authenticated primary connection, signed summaries and the selected
prepared certificate. Rotating primary handoffs are an experimental policy.

Both modes require a connected quorum and retained history.
After a timeout, replicas change views and carry forward the highest
prepared value in the new view's evidence, if any. The initial timeout
is 2,000 ms and backs off on repeated failures. Set `PBFT_TIMEOUT_MS` in
either notebook cell or use the CLI. For a short local failover test, run

```bash
python3 scripts/local.py --protocol pbft_fixed --pbft-timeout-ms 200 --crash 1@4
```

Keep the timeout above normal consensus and handoff times. Each replica
retains the last 1,000 decisions and commit certificates in memory. A
lagging replica can request and verify missing decisions in order.
A successful fetch unlocks the next one immediately. The 250 ms retry
limit applies to duplicate requests for the same sequence. This
does not support a restart from disk. Replica logs report `new_views` and
`recovered_decisions` at shutdown. The client records `pbft_timeout_ms` in
the trial result for both PBFT modes.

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

These extend the Stellar Core fork's healthy multi-shot paths with
crash recovery. Both rotate normal-path leaders in replica ID order,
with their native overlap enabled.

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

  New trials record `recovery=suffix_view_change`. Both notebook cells
  reject mixed recovery implementations. Replaying older failure runs
  with `first_unresolved_slot` keeps their **TetraBFT (adapted)** label.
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
rounds. They use the same individual client requests and two-group input
window as Shabdiz. This window can limit the number of real batches in
TetraBFT’s chain even at high client concurrency.

## Configure a trial

All processes read **the same file**, including comments and whitespace.
Connections fail at startup if the file contents differ.

| Setting | Meaning |
| --- | --- |
| `protocol shabdiz` | Choose `shabdiz`, `forget_it`, `tetrabft`, `simple_it`, `simple_it_bracha`, `pbft_fixed` or `pbft_rotating`. |
| `pbft_timeout_ms 2000` | Initial PBFT view timeout in milliseconds, from 1 to 600,000. |
| `skip_failed_leaders on` | Allow disconnect hints to expedite consensus recovery. Set `off` for the timer-only control. |
| `delta_ms 1000` | Delay bound Δ in milliseconds for Forget-IT, TetraBFT and Simple-IT, from 1 to 600,000. This setting does not inject delay. |
| `pipeline on` | Shabdiz can propose on a prepared parent. With `off` the leader waits for local parent commit. Only Shabdiz uses this setting. |
| `catch_up on` | Enable the paper’s Algorithm 2 for Shabdiz (default). Set `off` for Algorithm 1 alone. Independent of pipelining. |
| `replica_delay_us 0` | Added one-way consensus delivery delay in whole microseconds, from 0 to 1,000,000. Omit for normal delivery. |
| `batch_size 100` | Writes grouped by each replica. The serialized group must fit in 90,000 bytes. |
| `in_flight 400` | Total window across all workers. Use at least one batch, up to 1,000,000 writes. |
| `client_threads 2` | Worker count, from 1 to 256. The total window must divide evenly across these workers. |
| `warmup_seconds 2` | Time to run before counting ACKs. Zero skips warmup. |
| `seconds 10` | Measurement duration after warmup. |
| `replica 1 127.0.0.1 9101 12000` | Replica ID, IPv4 address, consensus port and client port. |

Use consecutive replica IDs from 1, in order. Shabdiz, TetraBFT, Simple-IT and PBFT accept 4 to 256 replicas.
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

For `n = 3f + 1`, Shabdiz targets up to `f` replica crashes with the
client running and the surviving quorum connected. The voter set stays fixed.
For other supported sizes the threshold is `n - floor((n-1)/3)`. A replica
can suspect a disconnected leader and send an early `Wish`, an optimization
inherited from the Stellar Core fork. Skipping that leader still needs a
quorum of wishes. The local failure signal never changes a vote threshold.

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
phase. The standalone application checks that a block's client group
immediately follows its parent, including when recovering a chain.

## Run on GCP

Use one VM per replica and one for the client. Build the same revision on
each VM using the commands above, stopping after `make -j4`. The process
listens on the configured **internal** IP. Allow the consensus port (9100
in the example) between the VMs, including the client for control messages.
The separate client port (12000) accepts the fork's plain TCP request
format. Restrict it to the client VM on the private network.

1. On your workstation, copy [gcp.conf](configs/gcp.conf) to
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
authenticated TLS 1.3 connection for consensus or experiment control. The lower ID initiates it. The client
prefers all replicas. All modes permit startup with a quorum after a
two-second grace period at each readiness stage.

## Read the results

The workload comes from the [Stellar Core research fork](https://github.com/tejas-shivanand-mane/stellar-core/tree/431cf4fc717754b52d97c3adb29d8e18f2f45bab).
One client process runs the fork's `shab_client` workers with `WORKLOAD_W`,
zero inter-request delay and a per-worker window. With two workers and
`in_flight 400`, each worker can have 200 requests outstanding.

1. Each worker sends one length-prefixed `requestId|transaction` frame per
   write to every replica over a separate TCP connection. A request ID
   identifies its ACK. A write ID determines its group and position.
2. Each replica uses the fork's two-group window to order writes by ID
   across connections. Leaders propose complete serialized groups. Replicas
   apply the parsed writes to the same kind of string key/value map as the fork.
3. Replica 1 returns individual 64-bit request IDs to the issuing sockets
   after execution. Multiple ACK IDs may share a socket write. An operation
   arriving after its group committed is acknowledged on arrival.
   If the response replica crashes, each worker switches to the
   lowest live ID. It registers outstanding request and write IDs on the
   replacement connection so that executed requests can be acknowledged
   immediately and pending ones upon execution. This control frame does
   not replay any transaction. Worker socket waits are bounded at six seconds
   to handle silent endpoints.

- `acked_ops` counts individual ACK samples received during the measurement
  window. `throughput_ops_sec` divides that count by the window duration.
  Mean latency uses each request's own send and ACK timestamps. Per-second
  `[CLIENT_SEC]` logs also report latency percentiles. The aggregate uses
  unrounded samples.
- `early_proposal_pct` covers the whole trial, including warmup and drain.
  It counts Shabdiz fast proposals sent before the leader committed the
  parent locally. The other protocols report null for `pipeline` and `catch_up`.
  The notebook leaves their early-proposal percentage blank.
- `client_frames_per_replica` counts individual requests sent during the run.
  Every verified replica must receive that many frames. `executed_ops` must match all
  ACKs including warmup and drain and equal `executed_batches × batch_size`.
  Every verified replica must report the same digest of its ordered execution history.
  The supervisor waits for complete groups and reports the uncommitted tail
  as `partial_ops`. It never adds padding requests.

Check `catch_up` and `verified_replicas` in each trial. The client checks
the ordered execution digest and counts of responding replicas, requires
at least the original quorum, and rejects conflicting results. When a peer
keeps a connection open without replying, the client can accept a matching
quorum after six seconds of verification. The notebook requires all replicas
for its normal comparisons. Proposal statistics cover the verified replicas.

The failure tests cover replica crashes in the in-memory write benchmark.
The workload client must stay up. Individual ACKs are measurement events
and provide no Byzantine client finality guarantee. The tests do not certify
arbitrary Byzantine behavior, unbounded partitions or process restarts.
The consensus adapter, TLS transport, event loop and logging differ from
Stellar Core. Earlier versions of this repository sent whole binary batches
from the client. Keep those results separate from individual-request runs.

## Code map

| File | Responsibility |
| --- | --- |
| [main.cpp](src/main.cpp) and [config.cpp](src/config.cpp) | Select a process role and validate shared settings. |
| [network.cpp](src/network.cpp) and [wire.h](src/wire.h) | Asio event loop, TLS connections, and length-prefixed binary frames. |
| [client.cpp](src/client.cpp) and [shab_client.cpp](src/stellar/shab_client.cpp) | Supervise a trial, send requests and measure ACKs. |
| [ingress.cpp](src/ingress.cpp) and [stellar/](src/stellar) | Receive requests, assemble groups, parse and execute writes, and return ACK IDs. |
| [replica.cpp](src/replica.cpp) | Stage inputs, apply ordered decisions, and report progress. |
| [shabdiz.cpp](src/shabdiz.cpp) and [forget_it.cpp](src/forget_it.cpp) | Translate network messages and local inputs into protocol events. |
| [TetraBFT.h](src/consensus/TetraBFT.h) and [TetraEvidence.h](src/consensus/TetraEvidence.h) | TetraBFT block voting and recovery evidence. |
| [SimpleIT.h](src/consensus/SimpleIT.h) | Simple-IT round progression, reliable notification and ordered delivery. |
| [pbft.cpp](src/pbft.cpp) and [PBFT.h](src/consensus/PBFT.h) | PBFT adapter, signed voting, primary changes and decision recovery. |
| [consensus/](src/consensus) | Protocol rules and timers ported from the research fork. See [NOTICE](NOTICE) for the source revision. |
