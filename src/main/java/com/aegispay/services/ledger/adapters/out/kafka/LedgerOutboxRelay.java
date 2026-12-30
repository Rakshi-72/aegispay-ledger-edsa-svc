package com.aegispay.services.ledger.adapters.out.kafka;

import com.aegispay.sdk.context.ContextHeaders;
import com.aegispay.sdk.core.RequestContext;
import com.aegispay.sdk.core.TenantId;
import com.aegispay.sdk.messaging.KafkaContextHeaders;
import com.aegispay.sdk.messaging.OutboxStore.OutboxMessage;
import com.aegispay.services.ledger.application.LedgerPorts.LedgerOutboxRelayPort;
import io.quarkus.scheduler.Scheduled;
import io.smallrye.reactive.messaging.MutinyEmitter;
import io.smallrye.reactive.messaging.kafka.api.OutgoingKafkaRecordMetadata;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Emitter;
import org.eclipse.microprofile.reactive.messaging.Message;

@ApplicationScoped
public class LedgerOutboxRelay {
    private static final Duration LEASE = Duration.ofSeconds(15);
    private static final int BATCH_SIZE = 50;
    private static final int MAX_ATTEMPTS = 5;

    private final LedgerOutboxRelayPort outboxPort;
    private final MutinyEmitter<byte[]> emitter;
    private final String workerId = "ledger-relay-" + UUID.randomUUID();

    @Inject
    public LedgerOutboxRelay(
            LedgerOutboxRelayPort outboxPort,
            @Channel("ledger-events-out") MutinyEmitter<byte[]> emitter) {
        this.outboxPort = outboxPort;
        this.emitter = emitter;
    }

    @Scheduled(every = "1s", delayed = "5s", concurrentExecution = Scheduled.ConcurrentExecution.SKIP)
    void scheduledRelay() {
        relayPendingBatch();
    }

    public int relayPendingBatch() {
        List<OutboxMessage> batch = outboxPort.claimPending(workerId, LEASE, BATCH_SIZE);
        int sentCount = 0;
        for (OutboxMessage outboxMessage : batch) {
            try {
                RecordHeaders headers = new RecordHeaders();
                String correlationId = outboxMessage.headers().getOrDefault(ContextHeaders.CORRELATION_ID, outboxMessage.eventId());
                RequestContext requestContext = new RequestContext(
                        new TenantId(outboxMessage.tenantId()), correlationId, null, outboxMessage.eventId(), "ledger-relay", "v1", null, Locale.ROOT);
                KafkaContextHeaders.inject(requestContext, headers);

                var metadata = OutgoingKafkaRecordMetadata.<String>builder()
                        .withKey(outboxMessage.partitionKey())
                        .withHeaders(headers)
                        .build();

                emitter.sendMessageAndAwait(Message.of(outboxMessage.payload()).addMetadata(metadata));
                outboxPort.markSent(outboxMessage.eventId());
                sentCount++;
            } catch (RuntimeException runtimeException) {
                outboxPort.markFailed(outboxMessage.eventId(), 1, MAX_ATTEMPTS, Duration.ofSeconds(5), runtimeException.getMessage());
            }
        }
        return sentCount;
    }
}
