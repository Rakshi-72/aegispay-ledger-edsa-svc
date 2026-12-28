package com.aegispay.services.ledger;

import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.aegispay.contract.events.v1.PaymentEventType;
import com.aegispay.contract.events.v1.PaymentEventV1;
import com.aegispay.sdk.core.Money;
import com.aegispay.sdk.core.TenantId;
import com.aegispay.sdk.messaging.AvroBinaryCodec;
import com.aegispay.services.ledger.adapters.out.kafka.LedgerOutboxRelay;
import com.aegispay.services.ledger.application.LedgerPorts.LedgerStore;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.smallrye.reactive.messaging.memory.InMemoryConnector;
import io.smallrye.reactive.messaging.memory.InMemorySink;
import io.smallrye.reactive.messaging.memory.InMemorySource;
import jakarta.enterprise.inject.Any;
import jakarta.inject.Inject;
import java.util.concurrent.TimeUnit;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

@QuarkusTest
@QuarkusTestResource(OidcTestResource.class)
class LedgerServiceAndRestTest {

    @Inject
    @Any
    InMemoryConnector connector;

    @Inject
    LedgerStore ledgerStore;

    @Inject
    LedgerOutboxRelay outboxRelay;

    @Test
    void consumesCapturedPaymentIdempotentlyAndServesBalancesWithEtagAndCursor() throws Exception {
        InMemorySource<byte[]> paymentSource = connector.source("payment-events-in");
        InMemorySink<byte[]> ledgerSink = connector.sink("ledger-events-out");
        ledgerSink.clear();

        byte[] capturedEvent = encodeEvent("evt-cap-1", PaymentEventType.CAPTURED, "merchant-ledger-1", "pay-100", "50.00", 1_700_000_001_000L);
        byte[] secondCapture = encodeEvent("evt-cap-2", PaymentEventType.CAPTURED, "merchant-ledger-1", "pay-101", "20.00", 1_700_000_002_000L);

        // 1. Deliver event #1 + duplicate replay of event #1
        paymentSource.send(capturedEvent);
        paymentSource.send(capturedEvent);

        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            var merchantAcc = ledgerStore.findAccount(new TenantId("merchant-ledger-1"), "merchant-payable");
            assertEquals(Money.of("48.50", "USD"), merchantAcc.orElseThrow().balance());
        });

        // 2. Deliver event #2 (verifies no double-counting of #1, adds +19.40 -> 67.90)
        paymentSource.send(secondCapture);
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            var merchantAcc = ledgerStore.findAccount(new TenantId("merchant-ledger-1"), "merchant-payable");
            assertEquals(Money.of("67.90", "USD"), merchantAcc.orElseThrow().balance());
        });

        // Double-entry system invariant: sum across all tenant accounts == $0.00
        assertEquals(Money.of("0.00", "USD"), ledgerStore.computeTotalSystemBalance(new TenantId("merchant-ledger-1")));

        String ledgerToken = OidcTestResource.token("merchant-ledger-1", "ledger:read");
        String otherTenantToken = OidcTestResource.token("other-merchant", "ledger:read");
        String wrongRoleToken = OidcTestResource.token("merchant-ledger-1", "payment:read");

        // Missing JWT -> 401; wrong role -> 403
        given().when().get("/v1/ledger/accounts/merchant-payable/balance").then().statusCode(401);
        given().auth().oauth2(wrongRoleToken).when().get("/v1/ledger/accounts/merchant-payable/balance").then().statusCode(403);

        // 3. REST balance endpoint returns ETag and supports 304 Not Modified
        String etag = given()
                .auth().oauth2(ledgerToken)
                .when()
                .get("/v1/ledger/accounts/merchant-payable/balance")
                .then()
                .statusCode(200)
                .header("ETag", notNullValue())
                .body("balance.amount", equalTo("67.90"))
                .extract()
                .header("ETag");

        given()
                .auth().oauth2(ledgerToken)
                .header("If-None-Match", etag)
                .when()
                .get("/v1/ledger/accounts/merchant-payable/balance")
                .then()
                .statusCode(304);

        // Cross-tenant isolation returns 404
        given()
                .auth().oauth2(otherTenantToken)
                .when()
                .get("/v1/ledger/accounts/merchant-payable/balance")
                .then()
                .statusCode(404);

        // 4. Keyset cursor pagination (limit=1 returns 1 item + nextCursor -> page 2 returns remaining item)
        String nextCursor = given()
                .auth().oauth2(ledgerToken)
                .queryParam("limit", 1)
                .when()
                .get("/v1/ledger/accounts/merchant-payable/entries")
                .then()
                .statusCode(200)
                .body("items", hasSize(1))
                .body("hasMore", equalTo(true))
                .extract()
                .path("nextCursor");

        given()
                .auth().oauth2(ledgerToken)
                .queryParam("limit", 1)
                .queryParam("cursor", nextCursor)
                .when()
                .get("/v1/ledger/accounts/merchant-payable/entries")
                .then()
                .statusCode(200)
                .body("items", hasSize(1))
                .body("hasMore", equalTo(false));

        // 5. Outbox emits 2 LedgerEventV1 messages (not 3)
        assertEquals(2, outboxRelay.relayPendingBatch());
        assertEquals(2, ledgerSink.received().size());
    }

    private static byte[] encodeEvent(
            String eventId, PaymentEventType type, String tenantId, String paymentId, String amount, long epochMs)
            throws Exception {
        PaymentEventV1 avro = PaymentEventV1.newBuilder()
                .setEventId(eventId)
                .setEventType(type)
                .setOccurredAtEpochMs(epochMs)
                .setTenantId(tenantId)
                .setCorrelationId("corr-" + eventId)
                .setPaymentId(paymentId)
                .setCustomerId("cust-1")
                .setAmountDecimal(amount)
                .setCurrency("USD")
                .build();
        return AvroBinaryCodec.encode(avro, PaymentEventV1.class);
    }
}
