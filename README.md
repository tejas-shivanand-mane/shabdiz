# Shabdiz

A standalone C++20 benchmark for Shabdiz, Forget-IT, TetraBFT, Simple-IT and PBFT.
They share a transport, client, write workload and measurements. One binary
runs either a replica or the client. There is no Stellar Core build step.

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
Set `CRASHES = ["1@2"]` to stop replica 1 after two client seconds in both
Shabdiz modes and the enabled PBFT variants. For PBFT, allow enough time
after the crash for a view change. Each trial checks the expected survivor
count. A healthy run expects all configured replicas.

Each `results/local-*/` folder contains trial configs, per-second client logs,
`trials.csv`, `summary.csv`, `comparison.csv`, and separate throughput and
latency figures in PNG and PDF. Set `REPLAY` to a folder to regenerate the
analysis. Comparisons use matched repetitions and report the percent change
in the mean of A relative to B and how often A had higher throughput.

## Vary the delay between replicas

Run the second code cell in [RunLocal.ipynb](RunLocal.ipynb) independently.
It tests the same seven modes by default, with four replicas,
two client workers, up to 400 outstanding individual writes, and batches
of 100. Algorithm 2 is off. The default sweep adds 0, 0.5, 1, 5, 10 and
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
  the measured time. Rotation includes failed IDs, so a stopped primary
  can cause another timeout each time its turn returns.

Both modes support up to `floor((n-1)/3)` crashes with a connected quorum.
After a timeout, replicas change views and carry forward the highest
prepared value in the new view's evidence, if any. The initial timeout
is 2,000 ms and backs off on repeated failures. Set `PBFT_TIMEOUT_MS` in
either notebook cell or use the CLI. For a short local failover test, run

```bash
python3 scripts/local.py --protocol pbft_fixed --pbft-timeout-ms 200 --crash 1@4
```

Keep the timeout above normal consensus and handoff times. Each replica
retains the last 1,000 decisions and commit certificates in memory. A
lagging replica can request and verify missing decisions in order. This
does not support a restart from disk. Replica logs report `new_views` and
`recovered_decisions` at shutdown. The client records `pbft_timeout_ms` in
the trial result for both PBFT modes.

## TetraBFT and Simple-IT

These implement the Stellar Core fork’s **fault-free multi-shot paths**.
Both rotate leaders in replica ID order and use a voting quorum of
`n - floor((n-1)/3)`. All replicas must stay connected for the benchmark.
The fork has no view change or recovery for these two protocols. The runner
rejects crash schedules for them. Their native overlap is always enabled.

- **TetraBFT** uses one digest vote per hash-linked block. Voting allows
  the next leader to propose. Voting for the child requires a notarized
  parent. Four consecutive notarizations finalize the oldest block. When
  a real batch still needs descendants and another batch is unavailable,
  leaders can propose up to three empty descendants. They count toward
  `proposals` only. They never execute writes or generate client ACKs.
- **Simple-IT** uses non-speculative reliable broadcast. `simple_it` selects
  optimistic broadcast and `simple_it_bracha` selects Bracha broadcast.
  The proposal identifies its parent by round. Votes carry a digest and
  COMMIT identifies only the round. Once a replica delivers a proposal
  with a safe parent and sends COMMIT, it can start the next round. A
  decided child delivers the safe prefix in order.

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

For `n = 3f + 1`, Shabdiz tolerates up to `f` replica crashes with the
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

For each view, each recipient counts the first Prepare and first Commit
from each sender, independently. Repeated votes are ignored. If the same
sender votes for A and later B in one phase, only A counts at that recipient.
This is stricter than counting distinct senders separately per block in
Algorithm 1, lines 35 and 39. Equivocation can delay a quorum. Honest senders
cast at most one vote per phase, so their votes are unaffected.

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
prefers all replicas. Shabdiz and PBFT permit startup with a quorum after a
two-second grace period at each readiness stage. The other protocols require all replicas.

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
   If the response replica crashes, each Shabdiz or PBFT worker switches to the
   lowest live ID. It registers outstanding request and write IDs on the
   replacement connection so that executed requests can be acknowledged
   immediately and pending ones upon execution. This control frame does
   not replay any transaction. Worker socket waits are bounded at six seconds
   in Shabdiz and PBFT to handle silent endpoints.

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
| [multishot.h](src/multishot.h) | TetraBFT block voting, Simple-IT round progression, wire messages and ordered finalization. |
| [pbft.cpp](src/pbft.cpp) and [PBFT.h](src/consensus/PBFT.h) | PBFT adapter, signed voting, primary changes and decision recovery. |
| [consensus/](src/consensus) | Protocol rules and timers ported from the research fork. See [NOTICE](NOTICE) for the source revision. |
