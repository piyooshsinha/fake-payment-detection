package com.fake.payment.processor.rules;

import java.io.Serializable;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Subjects that should not be alerted on.
 *
 * <p>Every real deployment needs these. A payroll account legitimately moves six figures, a
 * corporate NAT gateway legitimately fronts thousands of accounts, and a settlement account
 * legitimately makes hundreds of payments a minute. Without exemptions those three fire every
 * window forever, and the usual outcome is that someone mutes the whole rule.
 *
 * <p>Exemptions are per rule: an account exempted from the velocity rule is still checked by
 * the amount rule. A blanket exemption is available (rule id {@link #ALL_RULES}) but should be
 * rare — it is an account nobody is watching at all.
 *
 * <p>Held in configuration here, which is honest for this size. A deployment with more than a
 * handful should move them to a table with an owner, a reason, and an expiry, so that an
 * exemption granted during an incident does not quietly become permanent.
 */
public final class ExemptionPolicy implements Serializable {

    private static final long serialVersionUID = 1L;

    public static final String ALL_RULES = "*";

    /** ruleId (or {@link #ALL_RULES}) -> subjectType -> exempt subject ids. */
    private final Map<String, Map<String, Set<String>>> exemptions;

    private ExemptionPolicy(Map<String, Map<String, Set<String>>> exemptions) {
        this.exemptions = exemptions;
    }

    public static ExemptionPolicy none() {
        return new ExemptionPolicy(Collections.emptyMap());
    }

    public static Builder builder() {
        return new Builder();
    }

    public boolean isExempt(String ruleId, String subjectType, String subjectId) {
        if (subjectId == null) {
            return false;
        }
        return matches(ALL_RULES, subjectType, subjectId) || matches(ruleId, subjectType, subjectId);
    }

    public boolean isEmpty() {
        return exemptions.isEmpty();
    }

    private boolean matches(String ruleId, String subjectType, String subjectId) {
        Map<String, Set<String>> byType = exemptions.get(ruleId);
        if (byType == null) {
            return false;
        }
        Set<String> subjects = byType.get(subjectType);
        return subjects != null && subjects.contains(subjectId);
    }

    @Override
    public String toString() {
        return "ExemptionPolicy" + exemptions;
    }

    public static final class Builder {

        private final Map<String, Map<String, Set<String>>> exemptions = new TreeMap<>();

        /**
         * @param ruleId      a rule id, or {@link #ALL_RULES}
         * @param subjectType {@code ACCOUNT} or {@code IP}
         * @param subjectIds  comma-separated; blanks ignored so a trailing comma cannot
         *                    create an empty entry that matches nothing but looks configured
         */
        public Builder exempt(String ruleId, String subjectType, String subjectIds) {
            if (subjectIds == null || subjectIds.isBlank()) {
                return this;
            }
            Set<String> parsed = new TreeSet<>();
            for (String id : subjectIds.split(",")) {
                String trimmed = id.trim();
                if (!trimmed.isEmpty()) {
                    parsed.add(trimmed);
                }
            }
            if (parsed.isEmpty()) {
                return this;
            }
            exemptions.computeIfAbsent(ruleId.trim().toUpperCase(Locale.ROOT), k -> new TreeMap<>())
                    .computeIfAbsent(subjectType, k -> new HashSet<>())
                    .addAll(parsed);
            return this;
        }

        public ExemptionPolicy build() {
            Map<String, Map<String, Set<String>>> frozen = new HashMap<>();
            exemptions.forEach((ruleId, byType) -> {
                Map<String, Set<String>> frozenByType = new HashMap<>();
                byType.forEach((type, ids) -> frozenByType.put(type, Set.copyOf(ids)));
                frozen.put(ruleId, Collections.unmodifiableMap(frozenByType));
            });
            return new ExemptionPolicy(Collections.unmodifiableMap(frozen));
        }
    }
}
