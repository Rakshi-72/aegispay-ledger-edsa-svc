package com.aegispay.services.ledger.domain;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.aegispay.sdk.core.Money;
import com.aegispay.sdk.core.TenantId;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class LedgerDomainTest {

    @Test
    void rejectsUnbalancedOrSingleLineOrMixedCurrencyJournalEntries() {
        TenantId tenant = new TenantId("merchant-01");
        Instant now = Instant.now();

        assertThrows(IllegalArgumentException.class, () -> new JournalEntry(
                "e1", tenant, "p1", "single",
                List.of(new JournalLine("a1", EntryDirection.DEBIT, Money.of("10.00", "USD"))),
                now, 1));

        assertThrows(IllegalArgumentException.class, () -> new JournalEntry(
                "e2", tenant, "p1", "unbalanced",
                List.of(
                        new JournalLine("a1", EntryDirection.DEBIT, Money.of("10.00", "USD")),
                        new JournalLine("a2", EntryDirection.CREDIT, Money.of("9.99", "USD"))),
                now, 1));

        assertThrows(IllegalArgumentException.class, () -> new JournalEntry(
                "e3", tenant, "p1", "mixed",
                List.of(
                        new JournalLine("a1", EntryDirection.DEBIT, Money.of("10.00", "USD")),
                        new JournalLine("a2", EntryDirection.CREDIT, Money.of("10.00", "EUR"))),
                now, 1));
    }

    @Test
    void postingPlanAlwaysBalancesEvenWithOddCentRounding() {
        TenantId tenant = new TenantId("merchant-01");
        Instant now = Instant.now();

        for (String amt : List.of("50.00", "33.33", "1.01", "0.01")) {
            JournalEntry entry = PostingPlan.forCapture("e-" + amt, tenant, "p-1", Money.of(amt, "USD"), 290, now);
            Money netSystem = entry.lines().stream()
                    .map(JournalLine::signedDelta)
                    .reduce(Money.zero(entry.currency()), Money::add);
            assertEquals(Money.zero(entry.currency()), netSystem);
        }
    }
}
