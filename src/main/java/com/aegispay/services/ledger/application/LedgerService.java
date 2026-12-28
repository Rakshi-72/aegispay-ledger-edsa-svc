package com.aegispay.services.ledger.application;

import com.aegispay.sdk.apicompat.ProblemException;
import com.aegispay.sdk.context.RequestContextHolder;
import com.aegispay.sdk.core.IdGenerator;
import com.aegispay.sdk.core.Money;
import com.aegispay.sdk.core.ProblemDetail;
import com.aegispay.sdk.core.RequestContext;
import com.aegispay.sdk.observability.AuditLogger;
import com.aegispay.sdk.persistence.mongo.CursorCodec;
import com.aegispay.sdk.persistence.mongo.CursorCodec.CursorPage;
import com.aegispay.sdk.persistence.mongo.CursorCodec.KeysetCursor;
import com.aegispay.services.ledger.application.LedgerPorts.LedgerPostedEvent;
import com.aegispay.services.ledger.application.LedgerPorts.LedgerStore;
import com.aegispay.services.ledger.domain.JournalEntry;
import com.aegispay.services.ledger.domain.LedgerAccount;
import com.aegispay.services.ledger.domain.PostingPlan;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.time.Instant;
import org.eclipse.microprofile.config.inject.ConfigProperty;

@ApplicationScoped
public class LedgerService {
    private static final String CONSUMER_NAME = "ledger-payment-events-v1";

    private final LedgerStore store;
    private final int platformFeeBps;

    @Inject
    public LedgerService(
            LedgerStore store,
            @ConfigProperty(name = "aegis.ledger.fee-bps", defaultValue = "300") int platformFeeBps) {
        this.store = store;
        this.platformFeeBps = platformFeeBps;
    }

    public boolean processPaymentEvent(
            String eventId,
            String eventType,
            String paymentId,
            Money amount,
            Instant occurredAt) {
        RequestContext requestContext = RequestContextHolder.current();
        return store.inTransaction(() -> {
            if (!store.tryClaimInbox(CONSUMER_NAME, eventId, requestContext.tenantId())) {
                return false; // Duplicate Kafka delivery skipped safely
            }
            JournalEntry entry = switch (eventType) {
                case "CAPTURED" -> PostingPlan.forCapture(
                        IdGenerator.newId(), requestContext.tenantId(), paymentId, amount, platformFeeBps, occurredAt);
                case "REFUND_REQUESTED" -> PostingPlan.forRefund(
                        IdGenerator.newId(), requestContext.tenantId(), paymentId, amount, occurredAt);
                default -> null;
            };
            if (entry == null) {
                return true;
            }
            store.postEntryAndApplyBalances(entry);
            store.enqueueOutbox(new LedgerPostedEvent(
                    IdGenerator.newId(),
                    entry.entryId(),
                    requestContext.tenantId().value(),
                    requestContext.correlationId(),
                    paymentId,
                    entry.totalVolume(),
                    Instant.now()));
            AuditLogger.record("LEDGER_POST", "JOURNAL_ENTRY", entry.entryId(), "POSTED");
            return true;
        });
    }

    public LedgerAccount getAccountBalance(String accountId) {
        RequestContext requestContext = RequestContextHolder.current();
        return store.findAccount(requestContext.tenantId(), accountId)
                .orElseThrow(() -> new ProblemException(ProblemDetail.of(
                        404, "Account not found", "No ledger account exists for id " + accountId,
                        "LEDGER_ACCOUNT_NOT_FOUND", requestContext.correlationId())));
    }

    public CursorPage<JournalEntry> listEntries(String accountId, String cursorToken, int limit) {
        RequestContext requestContext = RequestContextHolder.current();
        KeysetCursor cursor = null;
        if (cursorToken != null && !cursorToken.isBlank()) {
            try {
                cursor = CursorCodec.decode(cursorToken);
            } catch (IllegalArgumentException invalidCursorException) {
                throw new ProblemException(ProblemDetail.of(
                        400, "Invalid cursor", invalidCursorException.getMessage(), "INVALID_CURSOR", requestContext.correlationId()));
            }
        }
        return store.listEntries(requestContext.tenantId(), accountId, cursor, limit);
    }
}
