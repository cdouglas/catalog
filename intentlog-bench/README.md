# intentlog-bench

Benchmark harnesses for the admissibility stack.

Two milestones:

- **M1 microbenchmarks** (`src/microbench`): closure-size sweep and per-intention admissibility cost sweep across rulebase sizes. Produces CSVs consumed by position paper's Feasibility Measurements subsection and by research paper's Admissibility Layer Cost subsection.
- **M2 replay harness** (`src/replay`): rate-controlled catalog-log appender with two state-machine sinks (Iceberg, byte-keyed KV). Produces CSVs consumed by research paper's Catalog-log Replay Visibility subsection.

## Build

```
bash build.sh
```

Produces `target/classes/{main,microbench,replay}`.

## Run M1

```
java -cp "target/classes/main;target/classes/microbench;<deps>" org.intentlog.bench.micro.Main
```

Outputs to `target/sweep/closure.csv` and `target/sweep/admit-cost.csv`.

## Run M2

```
java -cp "target/classes/main;target/classes/replay;<deps>" org.intentlog.bench.replay.Main
```

Outputs to `target/sweep/replay-visibility.csv`.

## Deps

- Java 17 (javac --release 17)
- intentlog-admissibility target/classes
- third-party-dlog target/third-party-dlog-1.12.0-atomicio-SNAPSHOT.jar
- antlr-runtime 3.5.3
- slf4j-api 1.7.36
- slf4j-simple 1.7.32

No Maven, no JMH. Plain `System.nanoTime()` harnesses with deliberate warmups.
