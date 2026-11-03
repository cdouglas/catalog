package com.github.dritter.hd.dlog.evaluator;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import com.github.dritter.hd.dlog.IEvaluator;
import com.github.dritter.hd.dlog.IFacts;
import com.github.dritter.hd.dlog.IRule;
import com.github.dritter.hd.dlog.Literal;
import com.github.dritter.hd.dlog.Predicate;
import com.github.dritter.hd.dlog.algebra.DataIterator;
import com.github.dritter.hd.dlog.algebra.ParameterValue;
import com.github.dritter.hd.dlog.parser.DlogParser;

import org.junit.Test;

public final class StratifiedEvaluatorTest {

    @Test
    public void parserAcceptsNotInBody() {
        final DlogParser p = new DlogParser();
        p.parse("h(X) :- p(X), not q(X).");
        final List<IRule> rules = p.getRules();
        assertEquals(1, rules.size());
        final List<Literal> body = rules.get(0).getBody();
        assertEquals(2, body.size());
        assertFalse(body.get(0).isNegated());
        assertTrue(body.get(1).isNegated());
        assertEquals("q", body.get(1).getPredicate().getName());
    }

    @Test
    public void grammarRejectsNegationInHead() {
        final DlogParser p = new DlogParser();
        assertThrows(IllegalArgumentException.class, () -> p.parse("not h(X) :- p(X)."));
    }

    @Test
    public void simpleStratifiedEval() {
        final DlogParser p = new DlogParser();
        p.parse("r(X) :- p(X), not q(X).");
        p.parse("p(1). p(2). q(1).");
        final StratifiedEvaluator eval = new StratifiedEvaluator(p.getRules());
        final Collection<IFacts> result = eval.eval(p.getFacts());

        final Set<Object> r = extensionOf(result, Predicate.create("r", 1));
        assertEquals(set(2), r);
    }

    @Test
    public void twoStratumEval() {
        final DlogParser p = new DlogParser();
        p.parse("c(X) :- a(X), not b(X). d(X) :- c(X).");
        p.parse("a(1). a(2). b(1).");
        final StratifiedEvaluator eval = new StratifiedEvaluator(p.getRules());
        final Collection<IFacts> result = eval.eval(p.getFacts());

        final Set<Object> c = extensionOf(result, Predicate.create("c", 1));
        final Set<Object> d = extensionOf(result, Predicate.create("d", 1));
        assertEquals(set(2), c);
        assertEquals(set(2), d);
    }

    @Test
    public void unstratifiableRejection() {
        final DlogParser p = new DlogParser();
        p.parse("p(X) :- not q(X). q(X) :- not p(X).");
        try {
            new StratifiedEvaluator(p.getRules());
            fail("expected UnstratifiableException");
        } catch (final UnstratifiableException e) {
            // expected
        }
    }

    @Test
    public void positiveOnlyRulesetStillWorks() {
        final DlogParser p = new DlogParser();
        p.parse("t(X) :- s(X).");
        p.parse("s(1). s(2).");
        final IEvaluator eval = new StratifiedEvaluator(p.getRules());
        final Collection<IFacts> result = eval.eval(p.getFacts());

        final Set<Object> t = extensionOf(result, Predicate.create("t", 1));
        assertEquals(set(1, 2), t);
    }

    private static Set<Object> extensionOf(final Collection<IFacts> facts, final Predicate pred) {
        final Set<Object> values = new HashSet<Object>();
        for (final IFacts f : facts) {
            if (!f.getPredicate().equals(pred)) {
                continue;
            }
            final DataIterator di = f.getValues();
            di.open();
            ParameterValue<?>[] tuple;
            while ((tuple = di.next()) != null) {
                if (tuple.length == 1) {
                    values.add(tuple[0].get());
                } else {
                    final List<Object> row = new ArrayList<Object>();
                    for (final ParameterValue<?> v : tuple) {
                        row.add(v.get());
                    }
                    values.add(row);
                }
            }
            di.close();
        }
        return values;
    }

    private static Set<Object> set(final Object... elems) {
        final Set<Object> s = new HashSet<Object>();
        for (final Object e : elems) {
            s.add(e);
        }
        return s;
    }
}
