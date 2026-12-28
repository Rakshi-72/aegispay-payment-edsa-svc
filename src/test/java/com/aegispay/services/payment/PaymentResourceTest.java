package com.aegispay.services.payment;

import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.aegispay.contract.events.v1.PaymentEventType;
import com.aegispay.contract.events.v1.PaymentEventV1;
import com.aegispay.sdk.context.ContextHeaders;
import com.aegispay.sdk.messaging.AvroBinaryCodec;
import com.aegispay.services.payment.adapters.out.kafka.PaymentOutboxRelay;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.smallrye.reactive.messaging.memory.InMemoryConnector;
import io.smallrye.reactive.messaging.memory.InMemorySink;
import jakarta.enterprise.inject.Any;
import jakarta.inject.Inject;
import jakarta.ws.rs.core.MediaType;
import org.junit.jupiter.api.Test;

@QuarkusTest
@QuarkusTestResource(OidcTestResource.class)
class PaymentResourceTest {

    @Inject
    PaymentOutboxRelay outboxRelay;

    @Inject
    @Any
    InMemoryConnector connector;

    @Test
    void createsReplaysCapturesRefundsAndPublishesOutboxAvroEvent() throws Exception {
        InMemorySink<byte[]> sink = connector.sink("payment-events-out");
        sink.clear();

        String createBody = """
                {
                  "amount": { "amount": "50.00", "currency": "USD" },
                  "customerId": "cust-shirt-1",
                  "paymentMethodToken": "tok_visa_4242",
                  "referenceId": "order-100"
                }
                """;

        String merchantAToken = OidcTestResource.token("merchant-a", "payment:read", "payment:write");
        String merchantAReadOnly = OidcTestResource.token("merchant-a", "payment:read");
        String merchantBToken = OidcTestResource.token("merchant-b", "payment:read", "payment:write");
        String missingTenantToken = OidcTestResource.token(null, "payment:read", "payment:write");

        // 0. Unauthenticated, expired, wrong-audience, missing-tid, and wrong-role requests are rejected
        given().contentType(MediaType.APPLICATION_JSON).body(createBody)
                .when().post("/v1/payments").then().statusCode(401);
        given().contentType(MediaType.APPLICATION_JSON).auth().oauth2(OidcTestResource.expiredToken("merchant-a", "payment:write")).body(createBody)
                .when().post("/v1/payments").then().statusCode(401);
        given().contentType(MediaType.APPLICATION_JSON).auth().oauth2(OidcTestResource.wrongAudienceToken("merchant-a", "payment:write")).body(createBody)
                .when().post("/v1/payments").then().statusCode(401);
        given().contentType(MediaType.APPLICATION_JSON).auth().oauth2(missingTenantToken).body(createBody)
                .when().post("/v1/payments").then().statusCode(401);
        given().contentType(MediaType.APPLICATION_JSON).auth().oauth2(merchantAReadOnly).body(createBody)
                .when().post("/v1/payments").then().statusCode(403);

        // 1. Create + authorize payment (verified JWT tid=merchant-a; spoofed header is ignored!)
        String paymentId = given()
                .contentType(MediaType.APPLICATION_JSON)
                .auth().oauth2(merchantAToken)
                .header(ContextHeaders.TENANT_ID_INTERNAL, "merchant-b")
                .header(ContextHeaders.CORRELATION_ID, "corr-pay-1")
                .header(ContextHeaders.IDEMPOTENCY_KEY, "idem-create-0001")
                .body(createBody)
                .when()
                .post("/v1/payments")
                .then()
                .statusCode(201)
                .header("Deprecation", notNullValue())
                .header("Sunset", notNullValue())
                .header("Link", equalTo("</v2/payments>; rel=\"successor-version\""))
                .body("paymentId", notNullValue())
                .body("status", equalTo("AUTHORIZED"))
                .body("amount.amount", equalTo("50.00"))
                .extract()
                .path("paymentId");

        // 2. Idempotent replay returns identical paymentId + X-Idempotent-Replayed header
        given()
                .contentType(MediaType.APPLICATION_JSON)
                .auth().oauth2(merchantAToken)
                .header(ContextHeaders.IDEMPOTENCY_KEY, "idem-create-0001")
                .body(createBody)
                .when()
                .post("/v1/payments")
                .then()
                .statusCode(201)
                .header("X-Idempotent-Replayed", equalTo("true"))
                .body("paymentId", equalTo(paymentId));

        // 3. Reusing same Idempotency-Key with altered amount triggers 422 ProblemDetail
        given()
                .contentType(MediaType.APPLICATION_JSON)
                .auth().oauth2(merchantAToken)
                .header(ContextHeaders.IDEMPOTENCY_KEY, "idem-create-0001")
                .body("""
                        {
                          "amount": { "amount": "99.00", "currency": "USD" },
                          "customerId": "cust-shirt-1",
                          "paymentMethodToken": "tok_visa_4242"
                        }
                        """)
                .when()
                .post("/v1/payments")
                .then()
                .statusCode(422)
                .body("errorCode", equalTo("IDEMPOTENCY_PAYLOAD_MISMATCH"));

        // 4. Cross-tenant GET returns 404 (prevents BOLA/IDOR enumeration)
        given()
                .auth().oauth2(merchantBToken)
                .when()
                .get("/v1/payments/" + paymentId)
                .then()
                .statusCode(404);

        // 5. Capture + Refund
        given()
                .contentType(MediaType.APPLICATION_JSON)
                .auth().oauth2(merchantAToken)
                .header(ContextHeaders.IDEMPOTENCY_KEY, "idem-capture-0001")
                .body("{\"amount\":{\"amount\":\"50.00\",\"currency\":\"USD\"}}")
                .when()
                .post("/v1/payments/" + paymentId + "/capture")
                .then()
                .statusCode(200)
                .body("status", equalTo("CAPTURED"));

        given()
                .contentType(MediaType.APPLICATION_JSON)
                .auth().oauth2(merchantAToken)
                .header(ContextHeaders.IDEMPOTENCY_KEY, "idem-refund-0001")
                .body("{\"amount\":{\"amount\":\"10.00\",\"currency\":\"USD\"},\"reason\":\"size_exchange\"}")
                .when()
                .post("/v1/payments/" + paymentId + "/refund")
                .then()
                .statusCode(202)
                .body("status", equalTo("REFUNDED"));

        // 6. Trigger outbox relay and decode emitted Avro PaymentEventV1 messages
        int relayed = outboxRelay.relayPendingBatch();
        assertEquals(3, relayed);
        assertEquals(3, sink.received().size());

        PaymentEventV1 first = AvroBinaryCodec.decode(sink.received().get(0).getPayload(), PaymentEventV1.class);
        PaymentEventV1 second = AvroBinaryCodec.decode(sink.received().get(1).getPayload(), PaymentEventV1.class);
        PaymentEventV1 third = AvroBinaryCodec.decode(sink.received().get(2).getPayload(), PaymentEventV1.class);
        assertEquals(PaymentEventType.AUTHORIZED, first.getEventType());
        assertEquals(PaymentEventType.CAPTURED, second.getEventType());
        assertEquals(PaymentEventType.REFUND_REQUESTED, third.getEventType());
        assertEquals("merchant-a", first.getTenantId());
        assertEquals("50.00", first.getAmountDecimal());

        // 7. V2 endpoint shares the same orchestrator/domain, returns v2 fields, and omits Deprecation header
        String v2Id = given()
                .contentType(MediaType.APPLICATION_JSON)
                .auth().oauth2(merchantAToken)
                .header(ContextHeaders.IDEMPOTENCY_KEY, "idem-create-v2-0001")
                .body("""
                        {
                          "amount": { "amount": "75.00", "currency": "USD" },
                          "customerId": "cust-v2",
                          "paymentMethodToken": "tok_visa_4242",
                          "merchantOrderId": "ord-v2-77"
                        }
                        """)
                .when()
                .post("/v2/payments")
                .then()
                .statusCode(201)
                .header("Deprecation", nullValue())
                .body("merchantOrderId", equalTo("ord-v2-77"))
                .body("riskDecision", equalTo("ALLOW"))
                .body("schemaVersion", equalTo(2))
                .extract()
                .path("paymentId");

        given()
                .auth().oauth2(merchantAReadOnly)
                .when()
                .get("/v2/payments/" + v2Id)
                .then()
                .statusCode(200)
                .header("Deprecation", nullValue())
                .body("merchantOrderId", equalTo("ord-v2-77"));

        // Health probe remains unauthenticated for Kubernetes liveness/readiness
        given().when().get("/q/health/live").then().statusCode(200);
    }
}
