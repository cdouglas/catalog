package org.intentlog.bench.replay;

import org.intentlog.admissibility.AdmissibilityEvaluator;
import org.intentlog.bench.Clock;
import org.intentlog.bench.Histogram;
import org.intentlog.bench.micro.RulesetWorkload;

public final class ReplayHarness {

    private static final int RULEBASE_SIZE = 1000;
    private static final int STATE_FACTS = 1000;
    private static final String VERDICT = "admissible";

    private final double targetCommitsPerSec;
    private final long durationSeconds;

    public ReplayHarness(final double targetCommitsPerSec, final long durationSeconds) {
        this.targetCommitsPerSec = targetCommitsPerSec;
        this.durationSeconds = durationSeconds;
    }

    public ReplayReport run() throws InterruptedException {
        final String rules = RulesetWorkload.generateRules(RULEBASE_SIZE, VERDICT);
        final String state = RulesetWorkload.generateState(STATE_FACTS);
        final AdmissibilityEvaluator eval = new AdmissibilityEvaluator(rules);

        final IntentionWorkload workload = new IntentionWorkload();
        final CatalogLogAppender appender = new CatalogLogAppender(workload, targetCommitsPerSec, durationSeconds);

        final long stopAt = Clock.nowNanos() + (durationSeconds + 5) * 1_000_000_000L;
        final IcebergSinkReplayer ice = new IcebergSinkReplayer(appender, eval, state, stopAt);
        final KvSinkReplayer kv = new KvSinkReplayer(appender, eval, state, stopAt);

        final Thread tAppender = new Thread(appender::run, "appender");
        final Thread tIce = new Thread(ice, "iceberg-sink");
        final Thread tKv = new Thread(kv, "kv-sink");

        tIce.start();
        tKv.start();
        tAppender.start();

        tAppender.join();
        Thread.sleep(1000);
        tIce.join();
        tKv.join();

        return new ReplayReport(targetCommitsPerSec, durationSeconds, ice.visibility(), kv.visibility(), appender.size());
    }
}
