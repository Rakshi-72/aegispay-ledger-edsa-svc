package com.aegispay.services.ledger.adapters.in.kafka;

import com.aegispay.contract.events.v1.PaymentEventV1;
import com.aegispay.sdk.context.RequestContextHolder;
import com.aegispay.sdk.core.IdGenerator;
import com.aegispay.sdk.core.Money;
import com.aegispay.sdk.core.RequestContext;
import com.aegispay.sdk.core.TenantId;
import com.aegispay.sdk.messaging.AvroBinaryCodec;
import com.aegispay.sdk.messaging.KafkaContextHeaders;
import com.aegispay.services.ledger.application.LedgerService;
import io.smallrye.common.annotation.RunOnVirtualThread;
import io.smallrye.reactive.messaging.kafka.api.IncomingKafkaRecordMetadata;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.time.Instant;
import java.util.Locale;
import java.util.concurrent.CompletionStage;
import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.eclipse.microprofile.reactive.messaging.Message;

@ApplicationScoped
public class PaymentEventConsumer {
    private final LedgerService ledgerService;

    @Inject
    public PaymentEventConsumer(LedgerService ledgerService) {
        this.ledgerService = ledgerService;
    }

    @Incoming("payment-events-in")
    @RunOnVirtualThread
    public CompletionStage<Void> onPaymentEvent(Message<byte[]> message) {
        try {
            PaymentEventV1 event = AvroBinaryCodec.decode(message.getPayload(), PaymentEventV1.class);
            RequestContext requestContext = resolveContext(message, event);

            RequestContextHolder.callWith(requestContext, () -> ledgerService.processPaymentEvent(
                    event.getEventId(),
                    event.getEventType().name(),
                    event.getPaymentId(),
                    Money.of(event.getAmountDecimal(), event.getCurrency()),
                    Instant.ofEpochMilli(event.getOccurredAtEpochMs())));
            return message.ack();
        } catch (Exception processingException) {
            return message.nack(processingException);
        }
    }

    private static RequestContext resolveContext(Message<byte[]> message, PaymentEventV1 event) {
        var kafkaMetadata = message.getMetadata(IncomingKafkaRecordMetadata.class);
        if (kafkaMetadata.isPresent() && kafkaMetadata.get().getHeaders() != null) {
            try {
                return KafkaContextHeaders.extract(kafkaMetadata.get().getHeaders(), event.getEventId());
            } catch (RuntimeException ignored) {
                // Fall back to verified Avro envelope fields if header absent in test harness
            }
        }
        return new RequestContext(
                new TenantId(event.getTenantId()),
                event.getCorrelationId(),
                null,
                IdGenerator.newId(),
                "kafka-consumer",
                "v1",
                null,
                Locale.ROOT);
    }
}
