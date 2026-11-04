package org.intentlog.admissibility.bench;

import java.util.concurrent.TimeUnit;

import org.intentlog.admissibility.AdmissibilityEvaluator;
import org.intentlog.admissibility.Workload;
import org.intentlog.admissibility.WorkloadBuilder;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

/**
 * Sweep: how expensive is one admissibility check as a function of ruleset
 * size, catalog state size, and how many body atoms the specific intention
 * triggers. The matrix is intentionally small — 12 points — so a single JMH
 * fork fits in CI minutes.
 */
@BenchmarkMode(Mode.SampleTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 2, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(1)
@State(Scope.Benchmark)
public class AdmissibilityCostBenchmark {

    @Param({"10", "100", "1000"})
    public int rulesetSize;

    @Param({"100", "10000"})
    public int catalogStateSize;

    @Param({"1", "3"})
    public int rulesPerIntention;

    private AdmissibilityEvaluator eval;
    private String state;
    private String intention;

    @Setup(Level.Trial)
    public void setup() {
        final Workload w = new WorkloadBuilder(this.rulesetSize, this.catalogStateSize, this.rulesPerIntention).build();
        this.eval = new AdmissibilityEvaluator(w.rulesetText());
        this.state = w.stateFactsText();
        this.intention = w.intentionFactText();
    }

    @Benchmark
    public void admit(final Blackhole bh) {
        bh.consume(this.eval.admits(this.state, this.intention));
    }
}
