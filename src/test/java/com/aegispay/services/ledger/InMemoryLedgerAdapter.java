package com.aegispay.services.ledger;

import com.aegispay.sdk.context.ContextHeaders;
import com.aegispay.sdk.context.RequestContextHolder;
import com.aegispay.sdk.core.Money;
import com.aegispay.sdk.core.TenantId;
import com.aegispay.sdk.messaging.OutboxStore.OutboxMessage;
import com.aegispay.sdk.persistence.mongo.CursorCodec;
import com.aegispay.sdk.persistence.mongo.CursorCodec.CursorPage;
import com.aegispay.sdk.persistence.mongo.CursorCodec.KeysetCursor;
import com.aegispay.services.ledger.adapters.out.mongo.LedgerMongoAdapter;
import com.aegispay.services.ledger.application.LedgerPorts.LedgerOutboxRelayPort;
import com.aegispay.services.ledger.application.LedgerPorts.LedgerPostedEvent;
import com.aegispay.services.ledger.application.LedgerPorts.LedgerStore;
import com.aegispay.services.ledger.application.LedgerPorts.ReconciliationLockPort;
import com.aegispay.services.ledger.domain.JournalEntry;
import com.aegispay.services.ledger.domain.JournalLine;
import com.aegispay.services.ledger.domain.LedgerAccount;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Alternative;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

@Alternative
@Priority(1)
@ApplicationScoped
public class InMemoryLedgerAdapter implements LedgerStore, LedgerOutboxRelayPort, ReconciliationLockPort {
    private final Set<String> inbox = ConcurrentHashMap.newKeySet();
    private final Map<String, LedgerAccount> accounts = new ConcurrentHashMap<>();
    private final List<JournalEntry> entries = new ArrayList<>();
    private final Map<String, OutboxEntry> outbox = new ConcurrentHashMap<>();
    private final AtomicLong outboxSeq = new AtomicLong();

    private static final class OutboxEntry {
        final long seq;
        final OutboxMessage message;
        volatile String status = "PENDING";

        OutboxEntry(long seq, OutboxMessage message) {
            this.seq = seq;
            this.message = message;
        }
    }

    @Override
    public <T> T inTransaction(Supplier<T> work) {
        return work.get();
    }

    @Override
    public boolean tryClaimInbox(String consumerName, String eventId, TenantId tenantId) {
        return inbox.add(consumerName + ":" + eventId);
    }

    @Override
    public synchronized void postEntryAndApplyBalances(JournalEntry entry) {
        entries.add(entry);
        Instant now = Instant.now();
        for (JournalLine line : entry.lines()) {
            String key = entry.tenantId().value() + ":" + line.accountId();
            accounts.compute(key, (k, existing) -> {
                Money current = existing == null ? Money.zero(line.amount().currency()) : existing.balance();
                long nextVer = existing == null ? 1L : existing.version() + 1;
                return new LedgerAccount(line.accountId(), entry.tenantId(), current.add(line.signedDelta()), nextVer, now);
            });
        }
    }

    @Override
    public Optional<LedgerAccount> findAccount(TenantId tenantId, String accountId) {
        return Optional.ofNullable(accounts.get(tenantId.value() + ":" + accountId));
    }

    @Override
    public synchronized CursorPage<JournalEntry> listEntries(
            TenantId tenantId, String accountId, KeysetCursor cursor, int limit) {
        List<JournalEntry> matched = entries.stream()
                .filter(e -> e.tenantId().equals(tenantId))
                .filter(e -> e.lines().stream().anyMatch(l -> l.accountId().equals(accountId)))
                .filter(e -> cursor == null
                        || e.postedAt().isBefore(cursor.createdAt())
                        || (e.postedAt().equals(cursor.createdAt()) && e.entryId().compareTo(cursor.id()) < 0))
                .sorted(Comparator.comparing(JournalEntry::postedAt).reversed()
                        .thenComparing(JournalEntry::entryId, Comparator.reverseOrder()))
                .limit(limit + 1L)
                .toList();
        boolean hasMore = matched.size() > limit;
        List<JournalEntry> items = hasMore ? matched.subList(0, limit) : matched;
        String nextCursor = hasMore
                ? CursorCodec.encode(new KeysetCursor(items.getLast().postedAt(), items.getLast().entryId()))
                : null;
        return new CursorPage<>(items, nextCursor, hasMore);
    }

    @Override
    public void enqueueOutbox(LedgerPostedEvent event) {
        String corrId = RequestContextHolder.current().correlationId();
        OutboxMessage msg = new OutboxMessage(
                event.eventId(),
                event.tenantId(),
                "aegis.ledger.events.v1",
                event.tenantId() + ":" + event.paymentId(),
                "ENTRY_POSTED",
                1,
                LedgerMongoAdapter.serializeAvro(event),
                Map.of(ContextHeaders.TENANT_ID_INTERNAL, event.tenantId(), ContextHeaders.CORRELATION_ID, corrId));
        outbox.put(event.eventId(), new OutboxEntry(outboxSeq.incrementAndGet(), msg));
    }

    @Override
    public Money computeTotalSystemBalance(TenantId tenantId) {
        return accounts.values().stream()
                .filter(a -> a.tenantId().equals(tenantId))
                .map(LedgerAccount::balance)
                .reduce(Money.of("0.00", "USD"), Money::add);
    }

    @Override
    public List<OutboxMessage> claimPending(String workerId, Duration lease, int batchSize) {
        return outbox.values().stream()
                .filter(e -> "PENDING".equals(e.status))
                .sorted(Comparator.comparingLong(e -> e.seq))
                .limit(batchSize)
                .peek(e -> e.status = "LEASED")
                .map(e -> e.message)
                .toList();
    }

    @Override
    public void markSent(String eventId) {
        OutboxEntry e = outbox.get(eventId);
        if (e != null) {
            e.status = "SENT";
        }
    }

    @Override
    public void markFailed(String eventId, int attempt, int maxAttempts, Duration backoff, String error) {
        OutboxEntry e = outbox.get(eventId);
        if (e != null) {
            e.status = attempt >= maxAttempts ? "DEAD" : "PENDING";
        }
    }

    @Override
    public boolean tryAcquire(String lockName, String ownerId, Duration lease) {
        return true;
    }

    @Override
    public void release(String lockName, String ownerId) {}
}
