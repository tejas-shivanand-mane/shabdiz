# Shabdiz

A standalone C++20 benchmark for Shabdiz and Forget-IT. Both protocols use
the same transport, client, write workload, and measurements. One binary
runs either a replica or the client. There is no Stellar Core build step.

## Run the local notebook

Open [RunLocal.ipynb](RunLocal.ipynb) in Jupyter and choose **Run All**.
Use a Python 3 kernel with pandas and Matplotlib and install the system packages
listed below. The notebook builds the benchmark, launches all local processes
and saves each trial, a paired comparison, and separate throughput and latency
plots under `results/local-*/`. The first code cell controls the experiment.

By default, four replicas run three pairs of Shabdiz trials at 200 and 400
outstanding writes. Each pair tests the pipeline both off and on. A standalone
copy of the notebook fetches a pinned revision of this repository on first use.
Run from a checkout to benchmark your local changes.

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

Use `python3 scripts/local.py --protocol forget_it` to run Forget-IT.
Flags apply to one run and leave the config file unchanged. You can also pass
a local config path, for example `python3 scripts/local.py configs/local.conf`.

## Configure a trial

All processes read **the same file**, including comments and whitespace.
Connections fail at startup if the file contents differ.

| Setting | Meaning |
| --- | --- |
| `protocol shabdiz` | Choose `shabdiz` or `forget_it`. |
| `pipeline on` | Shabdiz can propose on a prepared parent. With `off` the leader waits for local parent commit. Forget-IT ignores this setting. |
| `batch_size 100` | Writes per batch, from 1 to 16,384. |
| `in_flight 400` | Total outstanding writes across the client, a positive multiple of batch size up to 1,000,000. |
| `warmup_seconds 2` | Time to run before counting ACKs. Zero skips warmup. |
| `seconds 10` | Measurement duration after warmup. |
| `replica 1 127.0.0.1 9101` | Replica ID, local IPv4 address to bind and advertise, and TCP port. |

Use consecutive replica IDs from 1, in order. Shabdiz accepts 4 to 256 replicas.
Forget-IT requires `n = 3f + 1`, for example 4, 7, 16, 31, or 49.
Add or remove replica lines to change the size. Each IP and port pair must be
unique. The client needs no listening address.

## Run on GCP

Use one VM per replica and one for the client. Build the same revision on
each VM using the commands above, stopping after `make -j4`. The process
listens on the configured **internal** IP. Allow the configured TCP ports
between the trial VMs in the private network.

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
   public certificates for the cluster. The same keys can be reused across
   runs with the same members. Use a fresh key directory if membership changes.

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
then reads `/opt/bench-keys/2/`. Each pair uses one persistent mutually
authenticated TLS 1.3 connection. The lower ID initiates it. The client
waits for every replica to report that all links are ready before sending work.

## Read the results

One closed-loop client sends identical prebuilt batches to all replicas.
Each write sets a 64-bit value at one of a million keys. The random seed is
fixed. Each replica stages up to two batches of client input. Leaders rotate.
Replica 1 sends an ACK after executing a batch, and each ACK frees one slot
in the client's window.

- `throughput_ops_sec` is the number of writes acknowledged in the measurement
  window divided by its duration. `mean_latency_ms` measures from the start of
  client fanout to that ACK. All writes in a batch share a timestamp.
- `early_proposal_pct` is the percentage of proposals sent as Shabdiz fast
  proposals before the leader committed the parent locally. This includes
  warmup and drain. Replica 1 can acknowledge a batch while the next leader
  still awaits its own commit. Forget-IT runs one instance at a time and
  reports `pipeline: null`.
- After the window, the client stops issuing work and drains outstanding
  batches. Each replica checks the execution order and computes a rolling
  SHA-256 digest of the executed batch contents. The client requires every
  replica's final count and digest to match its input history before printing
  results. `executed_batches` includes warmup and drain. `acked_ops` excludes both.

This is a failure-free, in-memory research benchmark. A disconnected peer
aborts a trial. The single ACK is a measurement point. It provides no
Byzantine client finality guarantee. The harness does not implement durable
restart, failure injection, or reads. Prebatching and the standalone transport
change the workload, so compare runs made on this platform separately from
the earlier Stellar Core measurements.

## Code map

| File | Responsibility |
| --- | --- |
| [main.cpp](src/main.cpp) and [config.cpp](src/config.cpp) | Select a process role and validate shared settings. |
| [network.cpp](src/network.cpp) and [wire.h](src/wire.h) | Asio event loop, TLS connections, and length-prefixed binary frames. |
| [client.cpp](src/client.cpp) and [workload.h](src/workload.h) | Generate batches, measure ACKs, and define write execution. |
| [replica.cpp](src/replica.cpp) | Stage inputs, apply ordered decisions, and report progress. |
| [shabdiz.cpp](src/shabdiz.cpp) and [forget_it.cpp](src/forget_it.cpp) | Translate network messages and local inputs into protocol events. |
| [consensus/](src/consensus) | Protocol rules and timers ported from the research fork. See [NOTICE](NOTICE) for the source revision. |
