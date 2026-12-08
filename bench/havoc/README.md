# Contention campaigns on another host

The contention driver (`bench/run.sh`) runs one configuration at a time; a campaign of a few
hundred runs takes hours. This package runs one on a bigger host as several shards at once, each
a container with a hard memory limit: a JRE, a build of fileio-catalog's test classes with every
jar they need, and the campaign configurations. Nothing is built on the host.

## On the dev box: pack

    bench/havoc/pack.sh        # bench/build/bench-<stamp>.tar (a build of the tree as it is)

The build's commit (and whether the tree was dirty) is in `ctx/app/provenance.env` and in each
run's manifest. The package also holds a checkout of that commit (`ctx/app/src/fileio`, shallow,
with the build's diff applied if it was dirty), which `lab run` records as the run's repo (`u1`).

The image also carries python3 and labbook, from the labbook checkout `LABBOOK` names (default
`~/work/labbook`, as it is checked out; its commit, whether its tree was dirty, and the probe's and
the wheel's digests are in `provenance.env`, with the package's name): its probe, `envprobe.py`,
and its CLI, `lab`. Inside the container the drivers run the probe for each manifest's labbook
block (`labbook`: the machine's record, the code hash, repos, configuration file, store) and to
sample the host's load every 10 s into each run's `interference.jsonl`, never with the host's own
tools; `lab run` records a measurement that has no harness of its own (paper u1's JMH runs, below).
The CLI is a wheel of the checkout and the wheels of what it imports at its start (duckdb, pandas,
pyarrow, altair, vl-convert and the rest, about 130 MB for linux x86_64), at the versions its
`uv.lock` pins; the image installs them into a virtual environment in a stage of its own. They are
for the Python versions `LAB_PY` names (default `3.14`, the python3 of the default base,
`eclipse-temurin:17-jre`, which is Ubuntu 26.04): a base with another python3 fails the build
saying so, and `LAB_PY=3.12 bench/havoc/pack.sh` packs for havoc's `ce-fuzz:latest` (Ubuntu 24.04),
`LAB_PY="3.14 3.12"` for both. Packing needs pip, uv and the network. `run.sh` passes what the container cannot
see of its host: `LAB_HOST` (its name), `LAB_IMAGE` (the image's id), `LAB_CLOCK_SYNCED` (from
`timedatectl`, where it answers) and its `/etc/os-release`, mounted at `/run/host/os-release`;
and `LAB_CAMPAIGN` (the campaign's name), with `LAB_OPERATOR` and `LAB_SESSION` when set. The
package and a contention shard are the container's own (`LAB_PACKAGE`, `LAB_SHARD`).

## On the host: build and run

    tar xf bench-<stamp>.tar && cd bench-<stamp>
    ./run.sh build                                       # pulls eclipse-temurin:17-jre
    BASE=ce-fuzz:latest ./run.sh build                   # or builds on an image the host has
    ./run.sh campaign c1 c1-fa-scaling.json              # detached, JOBS shards
    ./run.sh status c1                                   # shards, and runs finished
    ./run.sh mem                                         # each shard's memory and CPU

A shard runs every JOBS-th run of the campaign's files, in order, so shards interleave over the
axes. Results go to `./out/<name>/<label>-<hash>/<stamp>-r<repetition>/` (manifest.json, ops.jsonl,
samples.jsonl); copy them back into the dev box's `bench/results/` and `lab ingest`. `JOBS`
(default 8) shards at once, each with `HEAP` (default 3g), a memory limit `MEM` (default HEAP and
2g, without swap, OOM score 1000: on a shared host the kernel kills this campaign's JVM first) and
`CPUS` (default 4). Runs sleep most of their time in the store's latency; a shard's CPU is its
replays and Iceberg's work, a core or two at 32 writers.

A run's timings are wall-clock: the host's other load shows in its CPU-bound parts (replay,
manifest writes), not in the latency it sleeps. Compare runs of one campaign on one host.

## The ingest benchmark and JMH, build against build

`run.sh ingest <name> <configs>` runs the ingest benchmark (IngestBench) in one container (16
CPUs, a 6g heap and a 12g limit unless `CPUS`, `HEAP` and `MEM` say otherwise: a capture runs 16
writers, and a JVM of 13 ingests past a 6g heap outgrew 8g), its
captures under `$OUT/<name>/captures/`. `run.sh jmh <name> <campaign...> -- <JMH args>` runs
`IngestFoldBench.fold` over every log those campaigns captured, its JSON in `$OUT/<name>/`. To
compare builds, pack each from a worktree of its commit and run them at once, one image each, so
the host's load falls on all alike:

    git worktree add ../wt-old <commit>
    ROOT=../wt-old bench/havoc/pack.sh                   # bench-<stamp>-<commit>.tar

    # on the host, per package (one OUT for all, so jmh sees every campaign's captures):
    IMAGE=ce-bench:old BASE=ce-fuzz:latest ./run.sh build
    OUT=~/data/bench-h1 IMAGE=ce-bench:old ./run.sh ingest h1-old h1-shapes.json
    OUT=~/data/bench-h1 IMAGE=ce-bench:new ./run.sh jmh j1-new h1-new h1-old -- -p batch=64 \
        -p committed=steady -f 1 -wi 3 -i 10

A build's records are in its own format, so each campaign captures its own logs, and a newer
build replays an older one's (a format change here only adds fields).

## Paper u1 on a cloud VM

`run.sh u1 [tables...]` runs paper u1 (ReplayBench's stage benchmarks: a record's decode, witness,
check and apply, on captured logs of inline manifest lists under the capture's encoding) in one container,
detached, on whatever host has Docker: a c7a.4xlarge (16 vCPUs, 32 GiB) is the sizing below. For
each table count (default 100, 1,000 and 10,000), in turn and never two steps at once, the
container's `u1` script

1. captures `CONFIG`'s run at that count (a file of `configs/`: `u1-capture-w4.json` by default,
   under manifest-window, or `u1-capture-w4-pv.json`, under partition-vector; ContentionBench, store `none`, 4
   writers: at 16 a compaction rarely lands and a capture stalls; the configuration's runs hash as
   the dev box's cap6 captures did);
2. checks the capture (`CaptureCheck`): its run finished, `log.bin` holds the records its manifest
   counts and reached `max_records`, no intention repeats an earlier one's id, and this build made
   it (the code hash);
3. runs ReplayBench's stage benchmarks on it as one `lab run` (labbook): labels `<campaign>-t100`,
   `<campaign>-t1k` and `<campaign>-t10k` (`u1-t100` in campaign `u1`), the campaign, the code hash the capture's (the class path's digest,
   `classpath-sha256`), the package's checkout of the build's commit as repo `fileio`, and as its
   config files the capture's `manifest.json` (so the run names the capture it replayed) and its
   `capture-check.json` (with the log's SHA-256). JMH runs as the annotations say (3 forks of 10
   warmup and 10 measured iterations of 5 s), `-Xmx12g` a fork, `-foe true`.

Under `$OUT/u1/` (`$OUT` default `./out`):

    captures/u1-capture-<config hash>-<SITE>-<UTC date>/<UTC start>-r0/   ContentionBench's run
    runs/<campaign>-<t100|t1k|t10k>/<UTC stamp>-<hex>/   lab run's: manifest.json, jmh.json,
                                         stdout.log, stderr.log, interference.jsonl, config/
    failed/<label>/<UTC stamp>-<hex>/    a lab run that failed or was stopped, out of runs/
    state/u1.log, state/t<tables>/       the script's log; each count's capture log, check, and
                                         the capture and run it accepted

`SITE` (default `aws`) names a capture apart from the dev box's capture of the same configuration,
which has the same config hash. A count whose lab run finished is skipped, and a count whose
capture passes its check on this build is not captured again: a step that fails stops the script,
and `run.sh u1` again goes on from that count. The defaults fit a c7a.4xlarge: `CPUS` 16, `HEAP`
10g (the captures', as on the dev box), `JMH_HEAP` 12g (each fork's, beside the 1g runner) and
`MEM` 20g (the larger + 8g). On the dev box (cap6) the captures took 45 minutes (40 of them at
10,000 tables) and JMH 20 minutes a count: about two hours in all. `JMH_ARGS` adds JMH arguments
after the benchmark's own, e.g. `JMH_ARGS="-f 1 -wi 1 -i 1 -w 1s -r 1s"` for a functional check of
the runner (not a result; give it its own `CAMPAIGN`).

The package must be of a tree whose changes are committed (or at least tracked): `lab run` reads
the package's checkout, and `u1` refuses one whose commit and dirty flag are not the build's. On the
dev box, then on the host (over ssh):

    bench/havoc/pack.sh                                  # bench/build/bench-<stamp>.tar
    scp bench/build/bench-<stamp>.tar <host>:

    tar xf bench-<stamp>.tar && cd bench-<stamp>
    ./run.sh build                                       # pulls eclipse-temurin:17-jre
    ./run.sh u1                                          # detached; ./run.sh u1 100 for one count
    ./run.sh status u1                                   # the container, and u1's last lines
    ./run.sh logs u1 0                                   # follow it (Ctrl-C leaves it running)

Back on the dev box, in fileio-catalog: the lab runs into `bench/results/runs/` (lab's runs
source; nothing else goes there), the captures into `bench/results/captures/` (kept as an extra),
and `state/` (the script's log, the captures' logs and checks) wherever is convenient:

    rsync -a <host>:bench-<stamp>/out/u1/runs/ bench/results/runs/
    rsync -a --exclude=.staging <host>:bench-<stamp>/out/u1/captures/ bench/results/captures/
    rsync -a <host>:bench-<stamp>/out/u1/state/ <somewhere>/u1-state-<site>-<date>/

On a host whose Docker runs as root the results are root's (readable; `sudo rm` them).
