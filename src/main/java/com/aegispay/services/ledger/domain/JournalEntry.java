package com.aegispay.services.ledger.domain;

import com.aegispay.sdk.core.Money;
import com.aegispay.sdk.core.TenantId;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Currency;
import java.util.List;
import java.util.Objects;

/**
 * Immutable double-entry journal entry guaranteeing SUM(DEBIT) == SUM(CREDIT) in a single currency.
 */
public record JournalEntry(
        String entryId,
        TenantId tenantId,
        String paymentId,
        String description,
        List<JournalLine> lines,
        Instant postedAt,
        int schemaVersion) {

    public JournalEntry {
        Objects.requireNonNull(entryId, "entryId must not be null");
        Objects.requireNonNull(tenantId, "tenantId must not be null");
        Objects.requireNonNull(paymentId, "paymentId must not be null");
        Objects.requireNonNull(postedAt, "postedAt must not be null");
        lines = List.copyOf(Objects.requireNonNull(lines, "lines must not be null"));
        if (lines.size() < 2) {
            throw new IllegalArgumentException("Double-entry JournalEntry requires at least 2 lines");
        }

        Currency currency = lines.getFirst().amount().currency();
        BigDecimal debits = BigDecimal.ZERO;
        BigDecimal credits = BigDecimal.ZERO;
        for (JournalLine line : lines) {
            if (!line.amount().currency().equals(currency)) {
                throw new IllegalArgumentException("All lines in a JournalEntry must share one currency");
            }
            if (line.direction() == EntryDirection.DEBIT) {
                debits = debits.add(line.amount().amount());
            } else {
                credits = credits.add(line.amount().amount());
            }
        }
        if (debits.compareTo(credits) != 0) {
            throw new IllegalArgumentException(
                    "Unbalanced JournalEntry: debits=" + debits + " credits=" + credits);
        }
    }

    public Currency currency() {
        return lines.getFirst().amount().currency();
    }

    public Money totalVolume() {
        BigDecimal creditSum = lines.stream()
                .filter(line -> line.direction() == EntryDirection.CREDIT)
                .map(line -> line.amount().amount())
                .reduce(BigDecimal.ZERO, BigDecimal::add);
        return new Money(creditSum, currency());
    }
}
