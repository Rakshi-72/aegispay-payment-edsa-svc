package com.aegispay.services.payment.application;

import com.aegispay.sdk.apicompat.IdempotencyStore;
import com.aegispay.sdk.core.Money;
import com.aegispay.sdk.core.TenantId;
import com.aegispay.sdk.messaging.OutboxStore.OutboxMessage;
import com.aegispay.services.payment.domain.Payment;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

public final class PaymentPorts {

    private PaymentPorts() {}

    public enum DomainEventType {
        AUTHORIZED, CAPTURED, VOIDED, REFUND_REQUESTED, FAILED
    }

    public record PaymentDomainEvent(
            String eventId,
            DomainEventType type,
            Instant occurredAt,
            String tenantId,
            String correlationId,
            String paymentId,
            String customerId,
            Money amount,
            Integer riskScore,
            String reason) {}

    public interface PaymentStore {
        <T> T inTransaction(Supplier<T> work);

        void save(Payment payment);

        Optional<Payment> findById(TenantId tenantId, String paymentId);

        void enqueueOutbox(PaymentDomainEvent event);
    }

    public interface PaymentIdempotencyPort extends IdempotencyStore {}

    public interface RiskClientPort {
        record RiskAssessment(boolean allowed, int score, String reason) {}

        RiskAssessment evaluate(TenantId tenantId, String paymentId, String customerId, Money amount);
    }

    public interface OutboxRelayPort {
        List<OutboxMessage> claimPending(String workerId, Duration lease, int batchSize);

        void markSent(String eventId);

        void markFailed(String eventId, int attempt, int maxAttempts, Duration backoff, String error);
    }
}
