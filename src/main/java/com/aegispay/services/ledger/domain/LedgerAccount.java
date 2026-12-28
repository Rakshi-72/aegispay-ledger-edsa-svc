package com.aegispay.services.ledger.domain;

import com.aegispay.sdk.core.Money;
import com.aegispay.sdk.core.TenantId;
import java.time.Instant;
import java.util.Objects;

public record LedgerAccount(
        String accountId,
        TenantId tenantId,
        Money balance,
        long version,
        Instant updatedAt) {

    public LedgerAccount {
        if (accountId == null || accountId.isBlank()) {
            throw new IllegalArgumentException("accountId must not be blank");
        }
        Objects.requireNonNull(tenantId, "tenantId must not be null");
        Objects.requireNonNull(balance, "balance must not be null");
        Objects.requireNonNull(updatedAt, "updatedAt must not be null");
    }
}
