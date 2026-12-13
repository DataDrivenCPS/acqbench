# acqbench-vm: the suite under a fixed CPU and memory budget

A container that stands in for a small VM: **4 CPUs and 8 GiB by default**,
changeable at start and while it runs. Everything inside shares that one
budget, including the containers it starts itself (the Timescale service for
`backend = "timescale"`, main's app containers), because it runs its own
Docker engine and their cgroups nest under its own.

It mirrors the `cloud-vm` used for the earlier remote runs: Ubuntu 24.04,
system Python 3.12, user `vmuser`, workspace at `~/NAWI`.

```bash
vm/benchvm up                             # build the image if needed, start with 4 CPUs / 8 GiB
vm/benchvm shell                          # shell inside, in the repo; acqbench is on PATH
vm/benchvm exec acqbench run matrices/smoke.toml
vm/benchvm resize --cpus 2 --memory 4g    # on the running box, no restart
vm/benchvm limits                         # what the kernel enforces right now
vm/benchvm down                           # remove the box; volumes are kept
```

Defaults come from `BENCH_CPUS`, `BENCH_MEMORY` and `BENCH_CPUSET` when set,
so `BENCH_CPUS=8 BENCH_MEMORY=16g vm/benchvm up` works too. `vm/benchvm` with
no arguments lists every command.

## How the limits are enforced

| Limit | Mechanism | Default |
|---|---|---|
| CPU time | cgroup `cpu.max` quota (`--cpus`), fractions allowed | 4 |
| Which CPUs | cgroup cpuset (`--cpuset auto`): P-cores first, highest-numbered first | 4,5,6,7 |
| Memory | cgroup `memory.max` (`--memory`) | 8 GiB |
| Swap | none (`memory.swap.max = 0`): hitting the cap is an OOM kill, as on a swapless VM | off |
| `/dev/shm` | tmpfs at half the memory, as on a VM; what is in it counts against the memory cap | 4 GiB |

**Why pin CPUs.** This host's Core Ultra 7 265F has 8 P-cores (CPUs 0–7,
5.3 GHz) and 12 E-cores (CPUs 8–19, 4.6 GHz). With a quota alone, threads move
between the two kinds and the same workload measures differently from one rep
to the next. `auto` pins to P-cores, and only adds E-cores past 8 CPUs (and
says so). It skips CPU 0, which takes most of the host's interrupts, while it
can. `--cpuset none` turns pinning off. `--cpuset 0-3` pins to an explicit list.

Pinning also makes `nproc` and `os.sched_getaffinity(0)` report the budget, so
libraries size themselves to the box, as they would on a real 4-vCPU VM.
Measured inside at the defaults: DuckDB 2.0 picks `threads = 4` and
`memory_limit = 6.3 GiB` (its 80%, of the 8 GiB cap rather than the host's
30 GiB). `polars.thread_pool_size()` and `pyarrow.cpu_count()` both report 4.
A saturated pinned box spends 0.2% of its time throttled by the quota. Unpinned,
the quota throttles every period.

## What still shows the host

A container is not a VM in one respect: some files describe the host.

- `/proc/cpuinfo`, `os.cpu_count()` and `psutil.cpu_count()` report all 20 host CPUs.
  Use `nproc` or `os.sched_getaffinity(0)`.
- `/proc/meminfo`, `free` and `psutil.virtual_memory()` report the host's RAM.
  The cap is in `/sys/fs/cgroup/memory.max`, and current use is in `memory.current`.
  The workloads that measure memory already read these.

`benchvm-limits` (inside) and `vm/benchvm limits` (outside) print the real
numbers from the cgroup files.

## Storage

- The repo's parent (`NAWI/`) is bind-mounted at `/home/vmuser/NAWI`, so
  `path:../acquirium` refs and sibling data resolve as they do on the host, and
  results land in your working tree. The container user has your UID, so the
  files stay yours.
- `venvs/` is masked by the `acqbench-vm-venvs` volume. A venv points at its
  interpreter by absolute path, so the host's per-ref venvs don't work inside,
  and the box's venvs don't work on the host.
- `acqbench-vm-cache` holds the uv cache. `acqbench-vm-docker` holds the inner
  engine's images, so Timescale is pulled once.
- `down` keeps all three volumes. `destroy` deletes them.

## Caveats

- **The container is privileged.** Running a Docker engine inside requires it.
  The alternative, mounting the host's Docker socket, would start Timescale
  *beside* the box, outside its budget, and defeat the point.
- **The box competes with the host's other work** on the CPUs it is pinned to.
  For quiet numbers, keep the desktop idle during a run, as you would on any
  shared machine.
- **`resize` changes CPU, memory and `/dev/shm` on the running box.** Processes
  already running keep the CPU affinity they started with until the kernel
  rebinds them. Start a new run after a resize rather than mid-run.
