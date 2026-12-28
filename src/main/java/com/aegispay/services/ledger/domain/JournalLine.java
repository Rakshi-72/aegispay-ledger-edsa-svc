package com.aegispay.services.ledger.domain;

import com.aegispay.sdk.core.Money;
import java.util.Objects;

public record JournalLine(String accountId, EntryDirection direction, Money amount) {
    public JournalLine {
        if (accountId == null || accountId.isBlank()) {
            throw new IllegalArgumentException("accountId must not be blank");
        }
        Objects.requireNonNull(direction, "direction must not be null");
        Objects.requireNonNull(amount, "amount must not be null");
        if (!amount.isPositive()) {
            throw new IllegalArgumentException("JournalLine amount must be strictly positive");
        }
    }

    public Money signedDelta() {
        return direction == EntryDirection.CREDIT ? amount : amount.negate();
    }
}
