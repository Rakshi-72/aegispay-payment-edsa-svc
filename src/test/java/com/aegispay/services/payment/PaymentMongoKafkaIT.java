package com.aegispay.services.payment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.aegispay.sdk.context.RequestContextHolder;
import com.aegispay.sdk.core.Money;
import com.aegispay.sdk.core.RequestContext;
import com.aegispay.sdk.core.TenantId;
import com.aegispay.sdk.testing.AegisContainerImages;
import com.aegispay.services.payment.adapters.out.mongo.PaymentMongoAdapter;
import com.aegispay.services.payment.application.PaymentPorts.DomainEventType;
import com.aegispay.services.payment.application.PaymentPorts.PaymentDomainEvent;
import com.aegispay.services.payment.domain.Payment;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import java.time.Instant;
import java.util.Locale;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

@Tag("docker-it")
@Testcontainers
class PaymentMongoKafkaIT {

    @Container
    static final MongoDBContainer MONGO = new MongoDBContainer(AegisContainerImages.MONGODB).withReplicaSet();

    @Test
    void persistsPaymentAndOutboxAtomicallyAndEnforcesTenantIsolation() throws Exception {
        try (MongoClient client = MongoClients.create(MONGO.getReplicaSetUrl())) {
            PaymentMongoAdapter adapter = new PaymentMongoAdapter(client, "payments_it_db", true);
            adapter.runMigrations();
            RequestContext tenantA = new RequestContext(
                    new TenantId("merchant-a"), "corr-it-1", null, "req-it-1", "u1", "v1", "k1", Locale.ROOT);
            RequestContext tenantB = new RequestContext(
                    new TenantId("merchant-b"), "corr-it-2", null, "req-it-2", "u2", "v1", "k2", Locale.ROOT);

            Instant now = Instant.now();
            Payment authorized = Payment.initiate("pay-it-1", tenantA.tenantId(), "cust-1", Money.of("50.00", "USD"), null, now)
                    .authorize(15, now)
                    .fold(ok -> ok, _ -> null);

            RequestContextHolder.runWith(tenantA, () -> adapter.inTransaction(() -> {
                adapter.save(authorized);
                adapter.enqueueOutbox(new PaymentDomainEvent(
                        "evt-it-1", DomainEventType.AUTHORIZED, now, "merchant-a", "corr-it-1",
                        "pay-it-1", "cust-1", Money.of("50.00", "USD"), 15, null));
                return null;
            }));

            RequestContextHolder.runWith(tenantA, () ->
                    assertTrue(adapter.findById(tenantA.tenantId(), "pay-it-1").isPresent()));
            RequestContextHolder.runWith(tenantB, () ->
                    assertTrue(adapter.findById(tenantB.tenantId(), "pay-it-1").isEmpty()));
            assertEquals(1, adapter.claimPending("worker-it", java.time.Duration.ofSeconds(10), 10).size());
        }
    }
}
