package org.intentlog.admissibility;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.github.dritter.hd.dlog.evaluator.UnstratifiableException;

import org.junit.jupiter.api.Test;

final class TestAdmissibilityEvaluator {

    @Test
    void admits_simple_positive() {
        final AdmissibilityEvaluator eval = new AdmissibilityEvaluator("admissible(X) :- allowed(X).");
        assertThat(eval.admits("allowed(1).", "request(1).")).isTrue();
    }

    @Test
    void admits_simple_negative() {
        final AdmissibilityEvaluator eval = new AdmissibilityEvaluator("admissible(X) :- allowed(X).");
        assertThat(eval.admits("", "request(1).")).isFalse();
    }

    @Test
    void admits_with_stratified_negation() {
        // admissible(X) iff allowed(X) and not blocked(X) — exercises the StratifiedEvaluator path.
        final AdmissibilityEvaluator eval = new AdmissibilityEvaluator(
            "admissible(X) :- allowed(X), not blocked(X).");
        // One row where "not blocked" holds -> admissible/1 non-empty.
        assertThat(eval.admits("allowed(1). allowed(2). blocked(2).", "request(1).")).isTrue();
        // All allowed rows are blocked -> admissible/1 empty.
        assertThat(eval.admits("allowed(1). blocked(1).", "request(1).")).isFalse();
    }

    @Test
    void admits_custom_verdict_predicate() {
        final AdmissibilityEvaluator eval = new AdmissibilityEvaluator("ok(X) :- allowed(X).");
        assertThat(eval.admits("allowed(5).", "request(5).", "ok")).isTrue();
        assertThat(eval.admits("allowed(5).", "request(5).")).isFalse();
    }

    @Test
    void constructor_rejects_unstratifiable() {
        assertThatThrownBy(() -> new AdmissibilityEvaluator("p(X) :- not q(X). q(X) :- not p(X)."))
            .isInstanceOf(UnstratifiableException.class);
    }
}
