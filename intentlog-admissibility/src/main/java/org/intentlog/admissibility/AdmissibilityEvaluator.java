package org.intentlog.admissibility;

import java.util.Collection;
import java.util.List;
import java.util.Objects;

import com.github.dritter.hd.dlog.IFacts;
import com.github.dritter.hd.dlog.IRule;
import com.github.dritter.hd.dlog.Predicate;
import com.github.dritter.hd.dlog.algebra.DataIterator;
import com.github.dritter.hd.dlog.algebra.ParameterValue;
import com.github.dritter.hd.dlog.evaluator.StratifiedEvaluator;
import com.github.dritter.hd.dlog.parser.DlogParser;

public final class AdmissibilityEvaluator {

    public static final String DEFAULT_VERDICT = "admissible";

    private final StratifiedEvaluator engine;

    public AdmissibilityEvaluator(final String rulesetText) {
        Objects.requireNonNull(rulesetText, "rulesetText");
        final DlogParser parser = new DlogParser();
        parser.parse(rulesetText);
        final List<IRule> rules = parser.getRules();
        // Also catches unstratifiability early via UnstratifiableException.
        this.engine = new StratifiedEvaluator(rules);
    }

    // Reparse state and intention per call: the sweep deliberately includes
    // text-to-EDB parsing in the admissibility cost, since callers vary both
    // between evaluations.
    public boolean admits(final String stateFactsText, final String intentionFactText) {
        return admits(stateFactsText, intentionFactText, DEFAULT_VERDICT);
    }

    public boolean admits(final String stateFactsText, final String intentionFactText, final String verdictPredicate) {
        Objects.requireNonNull(verdictPredicate, "verdictPredicate");
        final DlogParser parser = new DlogParser();
        // Both state and intention are injected as EDB facts; the ruleset lives in the engine.
        if (stateFactsText != null && !stateFactsText.isEmpty()) {
            parser.parse(stateFactsText);
        }
        if (intentionFactText != null && !intentionFactText.isEmpty()) {
            parser.parse(intentionFactText);
        }
        final Collection<IFacts> edb = parser.getFacts();
        final Collection<IFacts> result = this.engine.eval(edb);
        return hasNonEmptyExtension(result, verdictPredicate);
    }

    private static boolean hasNonEmptyExtension(final Collection<IFacts> facts, final String name) {
        for (final IFacts f : facts) {
            final Predicate p = f.getPredicate();
            if (!p.getName().equals(name)) {
                continue;
            }
            final DataIterator di = f.getValues();
            di.open();
            final ParameterValue<?>[] first = di.next();
            di.close();
            if (first != null) {
                return true;
            }
        }
        return false;
    }
}
