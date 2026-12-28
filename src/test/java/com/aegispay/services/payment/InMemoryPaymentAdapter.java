package com.aegispay.services.payment;

import com.aegispay.sdk.context.ContextHeaders;
import com.aegispay.sdk.context.RequestContextHolder;
import com.aegispay.sdk.core.TenantId;
import com.aegispay.sdk.messaging.OutboxStore.OutboxMessage;
import com.aegispay.services.payment.adapters.out.mongo.PaymentMongoAdapter;
import com.aegispay.services.payment.application.PaymentPorts.OutboxRelayPort;
import com.aegispay.services.payment.application.PaymentPorts.PaymentDomainEvent;
import com.aegispay.services.payment.application.PaymentPorts.PaymentIdempotencyPort;
import com.aegispay.services.payment.application.PaymentPorts.PaymentStore;
import com.aegispay.services.payment.domain.Payment;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Alternative;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

@Alternative
@Priority(1)
@ApplicationScoped
public class InMemoryPaymentAdapter implements PaymentStore, PaymentIdempotencyPort, OutboxRelayPort {
    private final Map<String, Payment> payments = new ConcurrentHashMap<>();
    private final Map<String, IdemEntry> idempotency = new ConcurrentHashMap<>();
    private final Map<String, OutboxEntry> outbox = new ConcurrentHashMap<>();
    private final AtomicLong outboxSeq = new AtomicLong();

    private record IdemEntry(String requestHash, StoredResponse completed) {}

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
    public void save(Payment payment) {
        payments.put(payment.tenantId().value() + ":" + payment.paymentId(), payment);
    }

    @Override
    public Optional<Payment> findById(TenantId tenantId, String paymentId) {
        return Optional.ofNullable(payments.get(tenantId.value() + ":" + paymentId));
    }

    @Override
    public void enqueueOutbox(PaymentDomainEvent event) {
        String corrId = RequestContextHolder.current().correlationId();
        OutboxMessage msg = new OutboxMessage(
                event.eventId(),
                event.tenantId(),
                "aegis.payment.events.v1",
                event.tenantId() + ":" + event.paymentId(),
                event.type().name(),
                1,
                PaymentMongoAdapter.serializeAvro(event),
                Map.of(ContextHeaders.TENANT_ID_INTERNAL, event.tenantId(), ContextHeaders.CORRELATION_ID, corrId));
        outbox.put(event.eventId(), new OutboxEntry(outboxSeq.incrementAndGet(), msg));
    }

    @Override
    public AcquireResult tryAcquire(TenantId tenantId, String idempotencyKey, String requestHash, Duration ttl) {
        String k = tenantId.value() + ":" + idempotencyKey;
        IdemEntry existing = idempotency.putIfAbsent(k, new IdemEntry(requestHash, null));
        if (existing == null) {
            return new AcquireResult.Acquired();
        }
        if (!existing.requestHash().equals(requestHash)) {
            return new AcquireResult.PayloadMismatch();
        }
        if (existing.completed() == null) {
            return new AcquireResult.InFlight();
        }
        return new AcquireResult.Replay(existing.completed());
    }

    @Override
    public void complete(TenantId tenantId, String idempotencyKey, StoredResponse response, Duration ttl) {
        idempotency.put(tenantId.value() + ":" + idempotencyKey, new IdemEntry(response.requestHash(), response));
    }

    @Override
    public void abort(TenantId tenantId, String idempotencyKey) {
        idempotency.remove(tenantId.value() + ":" + idempotencyKey);
    }

    @Override
    public List<OutboxMessage> claimPending(String workerId, Duration lease, int batchSize) {
        return outbox.values().stream()
                .filter(e -> "PENDING".equals(e.status))
                .sorted(java.util.Comparator.comparingLong(e -> e.seq))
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
}
