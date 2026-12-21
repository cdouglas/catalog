package org.intentlog.admissibility;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import com.github.dritter.hd.dlog.IFacts;
import com.github.dritter.hd.dlog.IRule;
import com.github.dritter.hd.dlog.Literal;
import com.github.dritter.hd.dlog.Predicate;
import com.github.dritter.hd.dlog.algebra.DataIterator;
import com.github.dritter.hd.dlog.algebra.ParameterValue;
import com.github.dritter.hd.dlog.evaluator.StratifiedEvaluator;
import com.github.dritter.hd.dlog.parser.DlogParser;

public final class AdmissibilityEvaluator {

    public static final String DEFAULT_VERDICT = "admissible";

    private final List<IRule> allRules;
    private final Map<String, List<IRule>> rulesByHead;
    private final Map<String, StratifiedEvaluator> engineByVerdict = new HashMap<>();
    private final StratifiedEvaluator fullEngine;
    private final boolean useSelectorIndex;

    public AdmissibilityEvaluator(final String rulesetText) {
        this(rulesetText, true);
    }

    public AdmissibilityEvaluator(final String rulesetText, final boolean useSelectorIndex) {
        Objects.requireNonNull(rulesetText, "rulesetText");
        final DlogParser parser = new DlogParser();
        parser.parse(rulesetText);
        this.allRules = List.copyOf(parser.getRules());
        this.rulesByHead = indexByHead(this.allRules);
        // Catches unstratifiability early via UnstratifiableException.
        this.fullEngine = new StratifiedEvaluator(this.allRules);
        this.useSelectorIndex = useSelectorIndex;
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
        final StratifiedEvaluator engine = this.useSelectorIndex
            ? engineFor(verdictPredicate)
            : this.fullEngine;
        final Collection<IFacts> result = engine.eval(edb);
        return hasNonEmptyExtension(result, verdictPredicate);
    }

    // The selector index: for a given verdict predicate, retain only rules
    // whose head is reachable by BFS over head-to-body predicate names. This
    // prunes to the dependency closure of the verdict and is the primitive
    // behind the position paper's cost claim.
    public int closureSize(final String verdictPredicate) {
        return reachableRules(verdictPredicate, this.rulesByHead).size();
    }

    private StratifiedEvaluator engineFor(final String verdictPredicate) {
        StratifiedEvaluator e = this.engineByVerdict.get(verdictPredicate);
        if (e != null) {
            return e;
        }
        final List<IRule> kept = reachableRules(verdictPredicate, this.rulesByHead);
        e = kept.isEmpty() ? this.fullEngine : new StratifiedEvaluator(kept);
        this.engineByVerdict.put(verdictPredicate, e);
        return e;
    }

    private static Map<String, List<IRule>> indexByHead(final List<IRule> rules) {
        final Map<String, List<IRule>> m = new HashMap<>();
        for (final IRule r : rules) {
            m.computeIfAbsent(r.getHead().getPredicate().getName(), k -> new ArrayList<>()).add(r);
        }
        return m;
    }

    private static List<IRule> reachableRules(final String start, final Map<String, List<IRule>> byHead) {
        final Set<String> visited = new HashSet<>();
        final Deque<String> q = new ArrayDeque<>();
        final List<IRule> kept = new ArrayList<>();
        q.add(start);
        while (!q.isEmpty()) {
            final String p = q.poll();
            if (!visited.add(p)) continue;
            final List<IRule> rs = byHead.get(p);
            if (rs == null) continue;
            for (final IRule r : rs) {
                kept.add(r);
                for (final Literal b : r.getBody()) {
                    final String name = b.getPredicate().getName();
                    if (!visited.contains(name)) q.add(name);
                }
            }
        }
        return kept;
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
