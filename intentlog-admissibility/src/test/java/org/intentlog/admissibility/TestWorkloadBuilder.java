package org.intentlog.admissibility;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import com.github.dritter.hd.dlog.IRule;
import com.github.dritter.hd.dlog.Literal;
import com.github.dritter.hd.dlog.parser.DlogParser;

import org.junit.jupiter.api.Test;

final class TestWorkloadBuilder {

    @Test
    void workloads_are_deterministic_for_same_seed() {
        final Workload a = new WorkloadBuilder(20, 100, 3).build();
        final Workload b = new WorkloadBuilder(20, 100, 3).build();
        assertThat(a.rulesetText()).isEqualTo(b.rulesetText());
        assertThat(a.stateFactsText()).isEqualTo(b.stateFactsText());
        assertThat(a.intentionFactText()).isEqualTo(b.intentionFactText());
    }

    @Test
    void main_rule_mentions_all_rulesPerIntention_predicates() {
        final int k = 3;
        final Workload w = new WorkloadBuilder(20, 100, k).build();
        final DlogParser parser = new DlogParser();
        parser.parse(w.rulesetText());
        final List<IRule> rules = parser.getRules();
        IRule main = null;
        for (final IRule r : rules) {
            if (r.getHead().getPredicate().getName().equals("admissible")) {
                main = r;
                break;
            }
        }
        assertThat(main).as("admissible rule present").isNotNull();
        assertThat(main.getBody()).hasSize(k);
        for (int i = 0; i < k; ++i) {
            final Literal body = main.getBody().get(i);
            assertThat(body.getPredicate().getName()).isEqualTo("p" + i);
            assertThat(body.getPredicate().getArity()).isEqualTo(2);
        }
    }

    @Test
    void state_has_catalogStateSize_facts() {
        final int size = 250;
        final Workload w = new WorkloadBuilder(20, size, 2).build();
        // Each state fact is one line of the form "pK(X,Y).\n".
        final long lines = w.stateFactsText().lines().filter(s -> !s.isBlank()).count();
        assertThat(lines).isEqualTo(size);
    }
}
