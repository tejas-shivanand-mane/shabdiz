# Shabdiz

Shabdiz is a signature-free protocol for multi-shot Byzantine consensus.
Its fast path pipelines proposals by letting the next leader extend a prepared
block before committing it locally.

This repository contains the [C++20 implementation](src/protocols/shabdiz) and
experiments comparing Shabdiz with IT-HS, Forget-IT, TetraBFT, Simple-IT, and PBFT.
All protocols share the same client, workload, and authenticated TLS transport.

## Installation

On Ubuntu or Debian, use a C++20 compiler, OpenSSL 3, and Python 3.10 or later.

```bash
sudo apt update
sudo apt install -y build-essential git libasio-dev libssl-dev openssl python3 python3-venv
git clone https://github.com/tejas-shivanand-mane/shabdiz.git
cd shabdiz
make -j4
```

## Verify the installation

```bash
python3 scripts/local.py
```

This starts four replicas and one client using [local.conf](configs/local.conf).
After a two-second warmup and ten seconds of measurement, the JSON output should
include `"verified_replicas": 4`, `throughput_ops_sec`, and `mean_latency_ms`.

## Run the experiments

From the repository root, install the notebook dependencies and start JupyterLab.

```bash
python3 -m venv ~/.venvs/shabdiz
source ~/.venvs/shabdiz/bin/activate
python -m pip install jupyterlab ipykernel pandas matplotlib
jupyter lab
```

| Environment | Experiments | Run | Regenerate figures |
| --- | --- | --- | --- |
| Local | Throughput, crash recovery, collection, memory, pipelining, one-way delay | [RunLocal.ipynb](RunLocal.ipynb) | [PostProcessLocal.ipynb](PostProcessLocal.ipynb) |
| Google Cloud | Client VM count, outstanding requests, single- and four-region scaling, crashes, reads, collection, memory, one-way delay | [RunGCP.ipynb](RunGCP.ipynb) | [PostProcessGCP.ipynb](PostProcessGCP.ipynb) |

Each experiment is one self-contained cell. Review `OPTIONS` and run that cell.
Both run notebooks default to `input_window_batches=14` per replica for
every protocol. Standalone configuration files still default to 8. The client
load sets a separate limit on outstanding requests. Each client broadcasts
individual YCSB operations over persistent replica connections. Benchmark 12
[counts a completion](docs/benchmark.md#read-the-results) after replies from
`f + 1` distinct replicas (6 at 16 replicas). Rerun load calibration after
upgrading. Postprocessing keeps older single-reply measurements separate.

Failure runs with `hints=True` remove crashed proposers from future
rotation after an agreed batch. Voting and client thresholds stay fixed.
See [failure comparisons](docs/benchmark.md#failure-comparisons) for the
timer-only control and the crash-stop assumptions.

To reproduce the **pipelining comparison**, run section 5 of `RunLocal.ipynb`.
It compares pipelining on and off with 0, 5, and 10 ms of added one-way delay
between replicas. Section 6 compares Shabdiz, TetraBFT and Forget-IT at
4 and 16 replicas. Edit `OPTIONS["sweeps"]` to choose sizes, loads and delays.

Local runs build the current checkout. GCP runs fetch `main` once per study
and build in the VM image's existing checkout. Set `CLOUD["repo_dir"]`
to its path (default `/home/tejas/shabdiz`).
For GCP, [install and authenticate the Google Cloud CLI](https://docs.cloud.google.com/sdk/docs/install-sdk),
review the [VM requirements](docs/benchmark.md#run-on-gcp), and edit `CLOUD`.
Preview the plan before setting `EXECUTE=True`, which creates billable VMs.

For GCP calibration, run section 1A to compare four and eight client VMs
at 800 outstanding requests. Review section 1A of `PostProcessGCP.ipynb`,
then set `client_vms` in 1B and sweep the outstanding request count.
Both cells default to 16 replicas. [Calibration details](docs/benchmark.md#selecting-client-concurrency).

For four regions, run 3A to compare 400, 600 and 800 outstanding requests
for Shabdiz, Forget-IT and TetraBFT. Review 3A in `PostProcessGCP.ipynb`
and enter the chosen tuples in `protocol_loads` in 3B for the size sweep.
Keep the same regions, zones, client placement and seed in both cells.
Both default to four client VMs and 16 replicas on real network paths.

## Results

Results are grouped by study, protocol and workload. For example,
section 1B can write to `results/gcp/outstanding/shabdiz/n16_load400_4x2x50_us-central1-c/repeat-01/`.

**Rerunning a combination replaces its previous repetitions.** To resume
a GCP experiment, keep the same `OPTIONS`, set `RESUME=True` and preview
with `EXECUTE=False`. Completed configurations are skipped. Incomplete ones
restart from their first repetition. The matching postprocessing cell
reads verified results across runs and writes tables and plots to `analysis/`.

[Experimental settings and protocol details](docs/benchmark.md) · [License](LICENSE-APACHE.txt) · [Credits](NOTICE)
