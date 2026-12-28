package com.aegispay.services.ledger.application;

import com.aegispay.sdk.core.Money;
import com.aegispay.sdk.core.TenantId;
import com.aegispay.sdk.messaging.OutboxStore.OutboxMessage;
import com.aegispay.sdk.persistence.mongo.CursorCodec.CursorPage;
import com.aegispay.sdk.persistence.mongo.CursorCodec.KeysetCursor;
import com.aegispay.services.ledger.domain.JournalEntry;
import com.aegispay.services.ledger.domain.LedgerAccount;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.function.Supplier;

public final class LedgerPorts {
    private LedgerPorts() {}

    public record LedgerPostedEvent(
            String eventId,
            String entryId,
            String tenantId,
            String correlationId,
            String paymentId,
            Money volume,
            Instant occurredAt) {}

    public interface LedgerStore {
        <T> T inTransaction(Supplier<T> work);

        boolean tryClaimInbox(String consumerName, String eventId, TenantId tenantId);

        void postEntryAndApplyBalances(JournalEntry entry);

        Optional<LedgerAccount> findAccount(TenantId tenantId, String accountId);

        CursorPage<JournalEntry> listEntries(TenantId tenantId, String accountId, KeysetCursor cursor, int limit);

        void enqueueOutbox(LedgerPostedEvent event);

        Money computeTotalSystemBalance(TenantId tenantId);
    }

    public interface LedgerOutboxRelayPort {
        java.util.List<OutboxMessage> claimPending(String workerId, Duration lease, int batchSize);

        void markSent(String eventId);

        void markFailed(String eventId, int attempt, int maxAttempts, Duration backoff, String error);
    }

    public interface ReconciliationLockPort {
        boolean tryAcquire(String lockName, String ownerId, Duration lease);

        void release(String lockName, String ownerId);
    }
}
