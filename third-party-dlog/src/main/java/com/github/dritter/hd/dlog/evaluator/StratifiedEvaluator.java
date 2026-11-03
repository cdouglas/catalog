package com.github.dritter.hd.dlog.evaluator;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.github.dritter.hd.dlog.BuiltInPredicates;
import com.github.dritter.hd.dlog.Facts;
import com.github.dritter.hd.dlog.IEvaluator;
import com.github.dritter.hd.dlog.IFacts;
import com.github.dritter.hd.dlog.IRule;
import com.github.dritter.hd.dlog.Literal;
import com.github.dritter.hd.dlog.NaiveRecursiveEvaluator;
import com.github.dritter.hd.dlog.Predicate;
import com.github.dritter.hd.dlog.Rule;
import com.github.dritter.hd.dlog.algebra.DataIterator;
import com.github.dritter.hd.dlog.algebra.FillableTableIterator;
import com.github.dritter.hd.dlog.algebra.ParameterValue;

public final class StratifiedEvaluator implements IEvaluator {

    private static final String SYNTH_PREFIX = "__not__";

    private final List<List<IRule>> strata;

    public StratifiedEvaluator(final List<IRule> rules) {
        this.strata = stratify(rules);
    }

    @Override
    public Collection<IFacts> eval(final Collection<IFacts> facts) {
        Map<Predicate, FillableTableIterator> accumulated = materialize(facts);

        for (int k = 0; k < this.strata.size(); ++k) {
            final List<IRule> stratumRules = this.strata.get(k);
            if (stratumRules.isEmpty()) {
                continue;
            }
            // Invariant: every predicate referenced negatively in stratumRules
            // belongs to a strictly lower stratum, so accumulated holds its
            // complete extension. The complement over the active domain is a
            // sound reification of `not p`.
            final Map<Predicate, FillableTableIterator> synthetic = new HashMap<Predicate, FillableTableIterator>();
            final Set<ParameterValue<?>> stratumDomain = activeDomain(accumulated);
            final List<IRule> rewritten = new ArrayList<IRule>(stratumRules.size());
            for (final IRule r : stratumRules) {
                rewritten.add(rewriteRule(r, k, accumulated, synthetic, stratumDomain));
            }

            final Collection<IFacts> input = snapshot(accumulated);
            for (final Map.Entry<Predicate, FillableTableIterator> e : synthetic.entrySet()) {
                input.add(Facts.create(e.getKey(), e.getValue()));
            }

            final Collection<IFacts> stratumResult = new NaiveRecursiveEvaluator(rewritten).eval(input);
            mergeInto(accumulated, stratumResult);
        }

        return snapshot(accumulated);
    }

    private IRule rewriteRule(final IRule rule, final int stratumIndex,
                              final Map<Predicate, FillableTableIterator> accumulated,
                              final Map<Predicate, FillableTableIterator> synthetic,
                              final Set<ParameterValue<?>> stratumDomain) {
        boolean anyNegated = false;
        for (final Literal l : rule.getBody()) {
            if (l.isNegated()) {
                anyNegated = true;
                break;
            }
        }
        if (!anyNegated) {
            return rule;
        }

        final List<Literal> newBody = new ArrayList<Literal>(rule.getBody().size());
        for (final Literal l : rule.getBody()) {
            if (!l.isNegated()) {
                newBody.add(l);
                continue;
            }
            final Predicate orig = l.getPredicate();
            final Predicate synth = Predicate.create(SYNTH_PREFIX + stratumIndex + "__" + orig.getName(), orig.getArity());
            if (!synthetic.containsKey(synth)) {
                synthetic.put(synth, buildComplement(orig, accumulated, stratumDomain));
            }
            newBody.add(Literal.create(synth, false, l.getParameters()));
        }
        return Rule.create(rule.getHead(), newBody);
    }

    // Textbook active-domain complement: enumerate the Cartesian product of
    // all constants observed so far and subtract p's extension. This is
    // intentionally naive; a smaller safe domain is a Task 2c optimisation.
    private FillableTableIterator buildComplement(final Predicate pred,
                                                   final Map<Predicate, FillableTableIterator> accumulated,
                                                   final Set<ParameterValue<?>> domain) {
        final Set<List<ParameterValue<?>>> extension = extensionOf(pred, accumulated);

        final FillableTableIterator out = new FillableTableIterator();
        final int arity = pred.getArity();
        if (arity == 0) {
            if (extension.isEmpty()) {
                out.add(new ParameterValue<?>[0]);
            }
            return out;
        }
        final List<ParameterValue<?>> dom = new ArrayList<ParameterValue<?>>(domain);
        final int[] idx = new int[arity];
        if (dom.isEmpty()) {
            return out;
        }
        while (true) {
            final ParameterValue<?>[] tuple = new ParameterValue<?>[arity];
            for (int i = 0; i < arity; ++i) {
                tuple[i] = dom.get(idx[i]);
            }
            if (!extension.contains(Arrays.asList(tuple))) {
                out.add(tuple);
            }
            int c = arity - 1;
            while (c >= 0) {
                idx[c]++;
                if (idx[c] < dom.size()) {
                    break;
                }
                idx[c] = 0;
                c--;
            }
            if (c < 0) {
                break;
            }
        }
        return out;
    }

    private Set<ParameterValue<?>> activeDomain(final Map<Predicate, FillableTableIterator> accumulated) {
        final Set<ParameterValue<?>> domain = new HashSet<ParameterValue<?>>();
        for (final FillableTableIterator it : accumulated.values()) {
            it.open();
            ParameterValue<?>[] tuple;
            while ((tuple = it.next()) != null) {
                for (final ParameterValue<?> v : tuple) {
                    domain.add(v);
                }
            }
            it.close();
        }
        return domain;
    }

    private Set<List<ParameterValue<?>>> extensionOf(final Predicate pred,
                                                     final Map<Predicate, FillableTableIterator> accumulated) {
        final Set<List<ParameterValue<?>>> ext = new HashSet<List<ParameterValue<?>>>();
        final FillableTableIterator it = accumulated.get(pred);
        if (it == null) {
            return ext;
        }
        it.open();
        ParameterValue<?>[] tuple;
        while ((tuple = it.next()) != null) {
            ext.add(Arrays.asList(tuple.clone()));
        }
        it.close();
        return ext;
    }

    private Map<Predicate, FillableTableIterator> materialize(final Collection<IFacts> facts) {
        final Map<Predicate, FillableTableIterator> out = new HashMap<Predicate, FillableTableIterator>();
        for (final IFacts f : facts) {
            FillableTableIterator fti = out.get(f.getPredicate());
            if (fti == null) {
                fti = new FillableTableIterator();
                out.put(f.getPredicate(), fti);
            }
            final DataIterator di = f.getValues();
            di.open();
            ParameterValue<?>[] tuple;
            while ((tuple = di.next()) != null) {
                fti.add(tuple);
            }
            di.close();
        }
        return out;
    }

    private Collection<IFacts> snapshot(final Map<Predicate, FillableTableIterator> accumulated) {
        final List<IFacts> out = new ArrayList<IFacts>(accumulated.size());
        for (final Map.Entry<Predicate, FillableTableIterator> e : accumulated.entrySet()) {
            final FillableTableIterator copy = new FillableTableIterator();
            e.getValue().open();
            ParameterValue<?>[] tuple;
            while ((tuple = e.getValue().next()) != null) {
                copy.add(tuple);
            }
            e.getValue().close();
            out.add(Facts.create(e.getKey(), copy));
        }
        return out;
    }

    private void mergeInto(final Map<Predicate, FillableTableIterator> accumulated,
                           final Collection<IFacts> delta) {
        for (final IFacts f : delta) {
            final Predicate p = f.getPredicate();
            FillableTableIterator target = accumulated.get(p);
            final Set<List<ParameterValue<?>>> seen = new HashSet<List<ParameterValue<?>>>();
            if (target == null) {
                target = new FillableTableIterator();
                accumulated.put(p, target);
            } else {
                target.open();
                ParameterValue<?>[] t;
                while ((t = target.next()) != null) {
                    seen.add(Arrays.asList(t.clone()));
                }
                target.close();
            }
            final DataIterator di = f.getValues();
            di.open();
            ParameterValue<?>[] tuple;
            while ((tuple = di.next()) != null) {
                final List<ParameterValue<?>> key = Arrays.asList(tuple.clone());
                if (seen.add(key)) {
                    target.add(tuple);
                }
            }
            di.close();
        }
    }

    private static List<List<IRule>> stratify(final List<IRule> rules) {
        final Map<Predicate, List<IRule>> byHead = new HashMap<Predicate, List<IRule>>();
        final Set<Predicate> allPreds = new LinkedHashSet<Predicate>();
        final Map<Predicate, Set<Predicate>> edges = new HashMap<Predicate, Set<Predicate>>();
        final Map<Predicate, Set<Predicate>> negEdges = new HashMap<Predicate, Set<Predicate>>();

        for (final IRule r : rules) {
            final Predicate h = r.getHead().getPredicate();
            allPreds.add(h);
            if (!byHead.containsKey(h)) {
                byHead.put(h, new ArrayList<IRule>());
            }
            byHead.get(h).add(r);
            if (!edges.containsKey(h)) {
                edges.put(h, new LinkedHashSet<Predicate>());
            }
            for (final Literal b : r.getBody()) {
                final Predicate bp = b.getPredicate();
                if (BuiltInPredicates.isBuiltIn(bp)) {
                    continue;
                }
                allPreds.add(bp);
                edges.get(h).add(bp);
                if (b.isNegated()) {
                    Set<Predicate> targets = negEdges.get(h);
                    if (targets == null) {
                        targets = new HashSet<Predicate>();
                        negEdges.put(h, targets);
                    }
                    targets.add(bp);
                }
            }
        }
        for (final Predicate p : allPreds) {
            if (!edges.containsKey(p)) {
                edges.put(p, new LinkedHashSet<Predicate>());
            }
        }

        final List<List<Predicate>> sccs = tarjan(allPreds, edges);

        for (final List<Predicate> scc : sccs) {
            if (scc.size() == 1) {
                final Predicate only = scc.get(0);
                if (edges.get(only).contains(only)) {
                    final Set<Predicate> negTargets = negEdges.get(only);
                    if (negTargets != null && negTargets.contains(only)) {
                        throw new UnstratifiableException("Negation through recursive predicate: " + only);
                    }
                }
                continue;
            }
            final Set<Predicate> inScc = new HashSet<Predicate>(scc);
            for (final Predicate from : scc) {
                final Set<Predicate> negTargets = negEdges.get(from);
                if (negTargets == null) {
                    continue;
                }
                for (final Predicate to : negTargets) {
                    if (inScc.contains(to)) {
                        throw new UnstratifiableException("Negation through predicate cycle: " + scc);
                    }
                }
            }
        }

        final Map<Predicate, Integer> sccIndex = new HashMap<Predicate, Integer>();
        for (int i = 0; i < sccs.size(); ++i) {
            for (final Predicate p : sccs.get(i)) {
                sccIndex.put(p, i);
            }
        }

        final int n = sccs.size();
        final List<Set<Integer>> sccEdges = new ArrayList<Set<Integer>>();
        final int[] indeg = new int[n];
        for (int i = 0; i < n; ++i) {
            sccEdges.add(new LinkedHashSet<Integer>());
        }
        for (final Predicate from : edges.keySet()) {
            final int fi = sccIndex.get(from);
            for (final Predicate to : edges.get(from)) {
                final int ti = sccIndex.get(to);
                if (fi != ti && sccEdges.get(fi).add(ti)) {
                    indeg[ti]++;
                }
            }
        }

        final List<Integer> order = new ArrayList<Integer>();
        final ArrayDeque<Integer> queue = new ArrayDeque<Integer>();
        for (int i = 0; i < n; ++i) {
            if (indeg[i] == 0) {
                queue.add(i);
            }
        }
        while (!queue.isEmpty()) {
            final int node = queue.pollFirst();
            order.add(node);
            for (final int next : sccEdges.get(node)) {
                indeg[next]--;
                if (indeg[next] == 0) {
                    queue.add(next);
                }
            }
        }
        // Edges run head -> body, so lower strata (body dependencies) must be
        // evaluated first. Reverse the topo order to get that.
        Collections.reverse(order);

        final List<List<IRule>> stratumRules = new ArrayList<List<IRule>>();
        for (final int sccIdx : order) {
            final List<IRule> rs = new ArrayList<IRule>();
            for (final Predicate p : sccs.get(sccIdx)) {
                if (byHead.containsKey(p)) {
                    rs.addAll(byHead.get(p));
                }
            }
            stratumRules.add(rs);
        }
        return stratumRules;
    }

    private static List<List<Predicate>> tarjan(final Set<Predicate> nodes,
                                                final Map<Predicate, Set<Predicate>> edges) {
        final Map<Predicate, Integer> index = new HashMap<Predicate, Integer>();
        final Map<Predicate, Integer> low = new HashMap<Predicate, Integer>();
        final Map<Predicate, Boolean> onStack = new HashMap<Predicate, Boolean>();
        final ArrayList<Predicate> stack = new ArrayList<Predicate>();
        final int[] counter = new int[] { 0 };
        final List<List<Predicate>> result = new ArrayList<List<Predicate>>();

        for (final Predicate p : nodes) {
            if (!index.containsKey(p)) {
                strongConnect(p, edges, index, low, onStack, stack, counter, result);
            }
        }
        return result;
    }

    private static void strongConnect(final Predicate v,
                                      final Map<Predicate, Set<Predicate>> edges,
                                      final Map<Predicate, Integer> index,
                                      final Map<Predicate, Integer> low,
                                      final Map<Predicate, Boolean> onStack,
                                      final ArrayList<Predicate> stack,
                                      final int[] counter,
                                      final List<List<Predicate>> result) {
        index.put(v, counter[0]);
        low.put(v, counter[0]);
        counter[0]++;
        stack.add(v);
        onStack.put(v, Boolean.TRUE);

        for (final Predicate w : edges.get(v)) {
            if (!index.containsKey(w)) {
                strongConnect(w, edges, index, low, onStack, stack, counter, result);
                low.put(v, Math.min(low.get(v), low.get(w)));
            } else if (Boolean.TRUE.equals(onStack.get(w))) {
                low.put(v, Math.min(low.get(v), index.get(w)));
            }
        }

        if (low.get(v).equals(index.get(v))) {
            final List<Predicate> component = new ArrayList<Predicate>();
            Predicate w;
            do {
                w = stack.remove(stack.size() - 1);
                onStack.put(w, Boolean.FALSE);
                component.add(w);
            } while (!w.equals(v));
            result.add(component);
        }
    }
}
