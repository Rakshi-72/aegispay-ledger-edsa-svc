package com.aegispay.services.ledger.adapters.out.mongo;

import com.aegispay.contract.events.v1.LedgerEventType;
import com.aegispay.contract.events.v1.LedgerEventV1;
import com.aegispay.sdk.context.ContextHeaders;
import com.aegispay.sdk.core.Money;
import com.aegispay.sdk.core.TenantId;
import com.aegispay.sdk.messaging.AvroBinaryCodec;
import com.aegispay.sdk.messaging.InboxDeduplicator;
import com.aegispay.sdk.messaging.OutboxStore;
import com.aegispay.sdk.messaging.OutboxStore.OutboxMessage;
import com.aegispay.sdk.persistence.mongo.CursorCodec;
import com.aegispay.sdk.persistence.mongo.CursorCodec.CursorPage;
import com.aegispay.sdk.persistence.mongo.CursorCodec.KeysetCursor;
import com.aegispay.sdk.persistence.mongo.MoneyCodec;
import com.aegispay.sdk.persistence.mongo.MongoMigrationRunner.MigrationStep;
import com.aegispay.sdk.persistence.mongo.MongoRetryExecutor;
import com.aegispay.sdk.persistence.mongo.TenantScopedCollection;
import com.aegispay.sdk.persistence.mongo.TenantScopedDatabase;
import com.aegispay.services.ledger.application.LedgerPorts.LedgerOutboxRelayPort;
import com.aegispay.services.ledger.application.LedgerPorts.LedgerPostedEvent;
import com.aegispay.services.ledger.application.LedgerPorts.LedgerStore;
import com.aegispay.services.ledger.application.LedgerPorts.ReconciliationLockPort;
import com.aegispay.services.ledger.domain.EntryDirection;
import com.aegispay.services.ledger.domain.JournalEntry;
import com.aegispay.services.ledger.domain.JournalLine;
import com.aegispay.services.ledger.domain.LedgerAccount;
import com.mongodb.MongoClientSettings;
import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.Sorts;
import com.mongodb.client.model.ValidationLevel;
import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Currency;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Supplier;
import org.bson.Document;
import org.bson.codecs.configuration.CodecRegistries;
import org.bson.codecs.configuration.CodecRegistry;
import org.bson.conversions.Bson;
import org.eclipse.microprofile.config.inject.ConfigProperty;

@ApplicationScoped
public class LedgerMongoAdapter implements LedgerStore, LedgerOutboxRelayPort, ReconciliationLockPort {
    private static final String ENTRIES_COLLECTION = "journal_entries";
    private static final String ACCOUNTS_COLLECTION = "accounts";
    private static final String INBOX_COLLECTION = "inbox_events";
    private static final String OUTBOX_COLLECTION = "outbox_events";
    private static final String LOCKS_COLLECTION = "distributed_locks";
    private static final String LEDGER_TOPIC = "aegis.ledger.events.v1";

    private static final ScopedValue<ClientSession> ACTIVE_SESSION = ScopedValue.newInstance();
    private static final TransactionOptions TX_OPTIONS = TransactionOptions.builder()
            .readConcern(ReadConcern.SNAPSHOT)
            .writeConcern(WriteConcern.MAJORITY)
            .build();

    private final MongoClient mongoClient;
    private final String databaseName;
    private final boolean autoMigrate;
    private final MongoRetryExecutor retryExecutor = new MongoRetryExecutor(4, Duration.ofMillis(25));
    private final CodecRegistry codecRegistry = CodecRegistries.fromRegistries(
            CodecRegistries.fromCodecs(new MoneyCodec()),
            MongoClientSettings.getDefaultCodecRegistry());

    @Inject
    public LedgerMongoAdapter(
            MongoClient mongoClient,
            @ConfigProperty(name = "quarkus.mongodb.database", defaultValue = "ledger_db") String databaseName,
            @ConfigProperty(name = "aegis.mongodb.auto-migrate", defaultValue = "true") boolean autoMigrate) {
        this.mongoClient = mongoClient;
        this.databaseName = databaseName;
        this.autoMigrate = autoMigrate;
    }

    void onStart(@Observes StartupEvent event) {
        if (autoMigrate) {
            runMigrations();
        }
    }

    public void runMigrations() {
        scopedDb().migrationRunner(LOCKS_COLLECTION, Clock.systemUTC()).applyPending(
                "ledger-" + UUID.randomUUID(),
                List.of(new MigrationStep(1, "init-double-entry-ledger-inbox-outbox", this::migrateV1)));
    }

    @Override
    public <T> T inTransaction(Supplier<T> work) {
        try {
            return retryExecutor.execute(() -> {
                try (ClientSession session = mongoClient.startSession()) {
                    return ScopedValue.where(ACTIVE_SESSION, session)
                            .call(() -> session.withTransaction(work::get, TX_OPTIONS));
                }
            });
        } catch (RuntimeException runtimeException) {
            throw runtimeException;
        } catch (Exception transactionException) {
            throw new IllegalStateException("MongoDB ledger transaction failed", transactionException);
        }
    }

    @Override
    public boolean tryClaimInbox(String consumerName, String eventId, TenantId tenantId) {
        if (!ACTIVE_SESSION.isBound()) {
            throw new IllegalStateException("Inbox check requires active MongoDB ClientSession");
        }
        return InboxDeduplicator.from(mongoClient.getDatabase(databaseName), INBOX_COLLECTION, Clock.systemUTC())
                .tryClaim(ACTIVE_SESSION.get(), consumerName, eventId, tenantId.value());
    }

    @Override
    public void postEntryAndApplyBalances(JournalEntry entry) {
        if (!ACTIVE_SESSION.isBound()) {
            throw new IllegalStateException("Ledger post requires active MongoDB ClientSession");
        }
        ClientSession session = ACTIVE_SESSION.get();
        TenantScopedDatabase scopedDatabase = scopedDb();

        scopedDatabase.collection(ENTRIES_COLLECTION).insertOne(session, toEntryDocument(entry));

        // Aggregate per-account deltas in ascending lexical order to eliminate deadlocks
        TreeMap<String, Money> orderedDeltas = new TreeMap<>(Comparator.naturalOrder());
        for (JournalLine line : entry.lines()) {
            orderedDeltas.merge(line.accountId(), line.signedDelta(), Money::add);
        }

        TenantScopedCollection<Document> accountsCollection = scopedDatabase.collection(ACCOUNTS_COLLECTION);
        Instant now = Instant.now();
        for (var accountDelta : orderedDeltas.entrySet()) {
            String accountId = accountDelta.getKey();
            Money delta = accountDelta.getValue();
            String accountDocumentId = entry.tenantId().value() + ":" + accountId;

            Document existingAccountDocument = accountsCollection.find(session, Filters.eq("_id", accountDocumentId)).first();
            long expectedVersion = existingAccountDocument == null ? 0L : existingAccountDocument.getLong("version");
            Money currentBalance = existingAccountDocument == null
                    ? Money.zero(delta.currency())
                    : readMoney(existingAccountDocument, "balance");
            Money updatedBalance = currentBalance.add(delta);

            Document updatedAccountDocument = new Document("_id", accountDocumentId)
                    .append("accountId", accountId)
                    .append("tenantId", entry.tenantId().value())
                    .append("balance", updatedBalance)
                    .append("version", expectedVersion + 1)
                    .append("updatedAt", Date.from(now));

            Bson filter = existingAccountDocument == null
                    ? Filters.eq("_id", accountDocumentId)
                    : Filters.and(Filters.eq("_id", accountDocumentId), Filters.eq("version", expectedVersion));
            var replaceResult = accountsCollection.replaceOne(
                    session, filter, updatedAccountDocument, new ReplaceOptions().upsert(existingAccountDocument == null));
            if (replaceResult.getMatchedCount() == 0 && replaceResult.getUpsertedId() == null) {
                throw new IllegalStateException("Optimistic concurrency conflict for account " + accountId);
            }
        }
    }

    @Override
    public Optional<LedgerAccount> findAccount(TenantId tenantId, String accountId) {
        Document accountDocument = scopedDb().collection(ACCOUNTS_COLLECTION)
                .find(Filters.eq("accountId", accountId))
                .first();
        if (accountDocument == null) {
            return Optional.empty();
        }
        return Optional.of(new LedgerAccount(
                accountDocument.getString("accountId"),
                new TenantId(accountDocument.getString("tenantId")),
                readMoney(accountDocument, "balance"),
                accountDocument.getLong("version"),
                accountDocument.getDate("updatedAt").toInstant()));
    }

    @Override
    public CursorPage<JournalEntry> listEntries(TenantId tenantId, String accountId, KeysetCursor cursor, int limit) {
        List<Bson> filterClauses = new ArrayList<>();
        filterClauses.add(Filters.eq("lines.accountId", accountId));
        if (cursor != null) {
            Date cursorTimestamp = Date.from(cursor.createdAt());
            filterClauses.add(Filters.or(
                    Filters.lt("postedAt", cursorTimestamp),
                    Filters.and(Filters.eq("postedAt", cursorTimestamp), Filters.lt("_id", cursor.id()))));
        }
        Bson filter = filterClauses.size() == 1 ? filterClauses.getFirst() : Filters.and(filterClauses);
        List<JournalEntry> fetchedEntries = new ArrayList<>();
        for (Document entryDocument : scopedDb().collection(ENTRIES_COLLECTION)
                .find(filter)
                .sort(Sorts.descending("postedAt", "_id"))
                .limit(limit + 1)) {
            fetchedEntries.add(fromEntryDocument(entryDocument));
        }
        boolean hasMore = fetchedEntries.size() > limit;
        List<JournalEntry> pageEntries = hasMore ? fetchedEntries.subList(0, limit) : fetchedEntries;
        String nextCursor = hasMore
                ? CursorCodec.encode(new KeysetCursor(pageEntries.getLast().postedAt(), pageEntries.getLast().entryId()))
                : null;
        return new CursorPage<>(pageEntries, nextCursor, hasMore);
    }

    @Override
    public void enqueueOutbox(LedgerPostedEvent event) {
        if (!ACTIVE_SESSION.isBound()) {
            throw new IllegalStateException("Outbox write requires active MongoDB ClientSession");
        }
        byte[] avroPayload = serializeAvro(event);
        Map<String, String> headers = Map.of(
                ContextHeaders.TENANT_ID_INTERNAL, event.tenantId(),
                ContextHeaders.CORRELATION_ID, event.correlationId());
        OutboxMessage outboxMessage = new OutboxMessage(
                event.eventId(),
                event.tenantId(),
                LEDGER_TOPIC,
                event.tenantId() + ":" + event.paymentId(),
                LedgerEventType.ENTRY_POSTED.name(),
                1,
                avroPayload,
                headers);
        outboxStore().enqueue(ACTIVE_SESSION.get(), outboxMessage);
    }

    @Override
    public Money computeTotalSystemBalance(TenantId tenantId) {
        BigDecimal total = BigDecimal.ZERO;
        Currency currency = Currency.getInstance("USD");
        for (Document accountDocument : scopedDb().collection(ACCOUNTS_COLLECTION).find(new Document())) {
            Money accountBalance = readMoney(accountDocument, "balance");
            currency = accountBalance.currency();
            total = total.add(accountBalance.amount());
        }
        return new Money(total, currency);
    }

    @Override
    public List<OutboxMessage> claimPending(String workerId, Duration lease, int batchSize) {
        return outboxStore().claimPending(workerId, lease, batchSize);
    }

    @Override
    public void markSent(String eventId) {
        outboxStore().markSent(eventId);
    }

    @Override
    public void markFailed(String eventId, int attempt, int maxAttempts, Duration backoff, String error) {
        outboxStore().markFailed(eventId, attempt, maxAttempts, backoff, error);
    }

    @Override
    public boolean tryAcquire(String lockName, String ownerId, Duration lease) {
        return scopedDb().distributedLock(LOCKS_COLLECTION, Clock.systemUTC()).tryAcquire(lockName, ownerId, lease);
    }

    @Override
    public void release(String lockName, String ownerId) {
        scopedDb().distributedLock(LOCKS_COLLECTION, Clock.systemUTC()).release(lockName, ownerId);
    }

    private TenantScopedDatabase scopedDb() {
        MongoDatabase mongoDatabase = mongoClient.getDatabase(databaseName).withCodecRegistry(codecRegistry);
        return new TenantScopedDatabase(mongoDatabase);
    }

    private OutboxStore outboxStore() {
        return OutboxStore.from(mongoClient.getDatabase(databaseName), OUTBOX_COLLECTION, Clock.systemUTC());
    }

    private void migrateV1(MongoDatabase mongoDatabase) {
        TenantScopedDatabase scopedDatabase = new TenantScopedDatabase(mongoDatabase);
        Document entryValidator = Document.parse("""
                {
                  "$jsonSchema": {
                    "bsonType": "object",
                    "required": ["_id", "tenantId", "paymentId", "lines", "postedAt", "schemaVersion"],
                    "properties": {
                      "tenantId": { "bsonType": "string" },
                      "lines": { "bsonType": "array", "minItems": 2 },
                      "schemaVersion": { "bsonType": "int", "minimum": 1 }
                    }
                  }
                }
                """);
        scopedDatabase.createCollectionIfAbsent(ENTRIES_COLLECTION, entryValidator, ValidationLevel.MODERATE);
        scopedDatabase.createIndex(ENTRIES_COLLECTION,
                Indexes.compoundIndex(Indexes.ascending("tenantId"), Indexes.ascending("lines.accountId"), Indexes.descending("postedAt"), Indexes.descending("_id")));
        scopedDatabase.createIndex(ACCOUNTS_COLLECTION,
                Indexes.compoundIndex(Indexes.ascending("tenantId"), Indexes.ascending("accountId")),
                new IndexOptions().unique(true));
        scopedDatabase.createIndex(INBOX_COLLECTION,
                Indexes.compoundIndex(Indexes.ascending("consumerName"), Indexes.ascending("eventId")),
                new IndexOptions().unique(true));
        scopedDatabase.createIndex(OUTBOX_COLLECTION,
                Indexes.compoundIndex(Indexes.ascending("status"), Indexes.ascending("nextAttemptAt")));
    }

    public static byte[] serializeAvro(LedgerPostedEvent event) {
        LedgerEventV1 ledgerEvent = LedgerEventV1.newBuilder()
                .setEventId(event.eventId())
                .setEventType(LedgerEventType.ENTRY_POSTED)
                .setOccurredAtEpochMs(event.occurredAt().toEpochMilli())
                .setTenantId(event.tenantId())
                .setCorrelationId(event.correlationId())
                .setEntryId(event.entryId())
                .setPaymentId(event.paymentId())
                .setAmountDecimal(event.volume().amount().toPlainString())
                .setCurrency(event.volume().currency().getCurrencyCode())
                .build();
        return AvroBinaryCodec.encode(ledgerEvent, LedgerEventV1.class);
    }

    private static Document toEntryDocument(JournalEntry entry) {
        List<Document> lineDocuments = entry.lines().stream()
                .map(line -> new Document("accountId", line.accountId())
                        .append("direction", line.direction().name())
                        .append("amount", line.amount()))
                .toList();
        return new Document("_id", entry.entryId())
                .append("tenantId", entry.tenantId().value())
                .append("paymentId", entry.paymentId())
                .append("description", entry.description())
                .append("lines", lineDocuments)
                .append("postedAt", Date.from(entry.postedAt()))
                .append("schemaVersion", entry.schemaVersion());
    }

    private static JournalEntry fromEntryDocument(Document entryDocument) {
        List<Document> lineDocuments = entryDocument.getList("lines", Document.class);
        List<JournalLine> lines = lineDocuments.stream()
                .map(lineDocument -> new JournalLine(
                        lineDocument.getString("accountId"),
                        EntryDirection.valueOf(lineDocument.getString("direction")),
                        readMoney(lineDocument, "amount")))
                .toList();
        return new JournalEntry(
                entryDocument.getString("_id"),
                new TenantId(entryDocument.getString("tenantId")),
                entryDocument.getString("paymentId"),
                entryDocument.getString("description"),
                lines,
                entryDocument.getDate("postedAt").toInstant(),
                entryDocument.getInteger("schemaVersion", 1));
    }

    private static Money readMoney(Document document, String fieldName) {
        Object rawValue = document.get(fieldName);
        if (rawValue instanceof Money money) {
            return money;
        }
        if (rawValue instanceof Document moneyDocument) {
            org.bson.types.Decimal128 amountDecimal = moneyDocument.get("amount", org.bson.types.Decimal128.class);
            String currencyCode = moneyDocument.getString("currency");
            if (amountDecimal != null && currencyCode != null) {
                return new Money(amountDecimal.bigDecimalValue(), Currency.getInstance(currencyCode));
            }
        }
        throw new IllegalStateException("Corrupt or missing Money field: " + fieldName);
    }
}
