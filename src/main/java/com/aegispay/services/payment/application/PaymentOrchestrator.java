package com.aegispay.services.payment.application;

import com.aegispay.sdk.apicompat.IdempotencyStore.AcquireResult;
import com.aegispay.sdk.apicompat.IdempotencyStore.StoredResponse;
import com.aegispay.sdk.apicompat.ProblemException;
import com.aegispay.sdk.context.RequestContextHolder;
import com.aegispay.sdk.core.IdGenerator;
import com.aegispay.sdk.core.Money;
import com.aegispay.sdk.core.ProblemDetail;
import com.aegispay.sdk.core.RequestContext;
import com.aegispay.sdk.core.Result;
import com.aegispay.sdk.observability.AuditLogger;
import com.aegispay.services.payment.application.PaymentPorts.DomainEventType;
import com.aegispay.services.payment.application.PaymentPorts.PaymentDomainEvent;
import com.aegispay.services.payment.application.PaymentPorts.PaymentIdempotencyPort;
import com.aegispay.services.payment.application.PaymentPorts.PaymentStore;
import com.aegispay.services.payment.application.PaymentPorts.RiskClientPort;
import com.aegispay.services.payment.domain.Payment;
import com.aegispay.services.payment.domain.PaymentError;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.function.Function;
import java.util.function.Supplier;

@ApplicationScoped
public class PaymentOrchestrator {
    private static final Duration IDEMPOTENCY_TTL = Duration.ofHours(24);

    public sealed interface MutationOutcome<T>
            permits MutationOutcome.Executed, MutationOutcome.Replayed {
        record Executed<T>(T value) implements MutationOutcome<T> {}
        record Replayed<T>(int statusCode, String bodyJson) implements MutationOutcome<T> {}
    }

    private final PaymentStore store;
    private final PaymentIdempotencyPort idempotency;
    private final RiskClientPort riskClient;

    @Inject
    public PaymentOrchestrator(
            PaymentStore store,
            PaymentIdempotencyPort idempotency,
            RiskClientPort riskClient) {
        this.store = store;
        this.idempotency = idempotency;
        this.riskClient = riskClient;
    }

    public MutationOutcome<Payment> createAndAuthorize(
            String idempotencyKey,
            String customerId,
            Money amount,
            String referenceId,
            Function<Payment, String> serializer) {
        String requestHash = sha256("CREATE:" + customerId + ":" + amount.amount() + ":" + amount.currency() + ":" + referenceId);
        return executeIdempotent(idempotencyKey, requestHash, 201, serializer, () -> {
            RequestContext requestContext = RequestContextHolder.current();
            Instant now = Instant.now();
            String paymentId = IdGenerator.newId();
            Payment initial = Payment.initiate(paymentId, requestContext.tenantId(), customerId, amount, referenceId, now);

            var riskAssessment = riskClient.evaluate(requestContext.tenantId(), paymentId, customerId, amount);
            if (!riskAssessment.allowed()) {
                Payment failed = unwrap(initial.fail(riskAssessment.reason(), riskAssessment.score(), now), requestContext.correlationId());
                store.inTransaction(() -> {
                    store.save(failed);
                    store.enqueueOutbox(new PaymentDomainEvent(
                            IdGenerator.newId(), DomainEventType.FAILED, now, requestContext.tenantId().value(),
                            requestContext.correlationId(), paymentId, customerId, amount, riskAssessment.score(), riskAssessment.reason()));
                    return null;
                });
                AuditLogger.record("PAYMENT_AUTHORIZE", "PAYMENT", paymentId, "BLOCKED");
                throw new ProblemException(ProblemDetail.of(
                        422, "Payment declined by risk policy", riskAssessment.reason(), "RISK_BLOCKED", requestContext.correlationId()));
            }

            Payment authorized = unwrap(initial.authorize(riskAssessment.score(), now), requestContext.correlationId());
            store.inTransaction(() -> {
                store.save(authorized);
                store.enqueueOutbox(new PaymentDomainEvent(
                        IdGenerator.newId(), DomainEventType.AUTHORIZED, now, requestContext.tenantId().value(),
                        requestContext.correlationId(), paymentId, customerId, amount, riskAssessment.score(), null));
                return null;
            });
            AuditLogger.record("PAYMENT_AUTHORIZE", "PAYMENT", paymentId, "SUCCESS");
            return authorized;
        });
    }

    public Payment getPayment(String paymentId) {
        RequestContext requestContext = RequestContextHolder.current();
        return store.findById(requestContext.tenantId(), paymentId)
                .orElseThrow(() -> new ProblemException(ProblemDetail.of(
                        404, "Payment not found", "No payment exists for id " + paymentId,
                        "PAYMENT_NOT_FOUND", requestContext.correlationId())));
    }

    public MutationOutcome<Payment> capture(
            String paymentId,
            String idempotencyKey,
            Money amount,
            Function<Payment, String> serializer) {
        String requestHash = sha256("CAPTURE:" + paymentId + ":" + amount.amount() + ":" + amount.currency());
        return executeIdempotent(idempotencyKey, requestHash, 200, serializer, () -> {
            RequestContext requestContext = RequestContextHolder.current();
            Instant now = Instant.now();
            Payment current = getPayment(paymentId);
            Payment captured = unwrap(current.capture(amount, now), requestContext.correlationId());
            store.inTransaction(() -> {
                store.save(captured);
                store.enqueueOutbox(new PaymentDomainEvent(
                        IdGenerator.newId(), DomainEventType.CAPTURED, now, requestContext.tenantId().value(),
                        requestContext.correlationId(), paymentId, captured.customerId(), amount, null, null));
                return null;
            });
            AuditLogger.record("PAYMENT_CAPTURE", "PAYMENT", paymentId, "SUCCESS");
            return captured;
        });
    }

    public MutationOutcome<Payment> refund(
            String paymentId,
            String idempotencyKey,
            Money amount,
            String reason,
            Function<Payment, String> serializer) {
        String requestHash = sha256("REFUND:" + paymentId + ":" + amount.amount() + ":" + amount.currency() + ":" + reason);
        return executeIdempotent(idempotencyKey, requestHash, 202, serializer, () -> {
            RequestContext requestContext = RequestContextHolder.current();
            Instant now = Instant.now();
            Payment current = getPayment(paymentId);
            Payment refunded = unwrap(current.requestRefund(amount, reason, now), requestContext.correlationId());
            store.inTransaction(() -> {
                store.save(refunded);
                store.enqueueOutbox(new PaymentDomainEvent(
                        IdGenerator.newId(), DomainEventType.REFUND_REQUESTED, now, requestContext.tenantId().value(),
                        requestContext.correlationId(), paymentId, refunded.customerId(), amount, null, reason));
                return null;
            });
            AuditLogger.record("PAYMENT_REFUND", "PAYMENT", paymentId, "ACCEPTED");
            return refunded;
        });
    }

    private MutationOutcome<Payment> executeIdempotent(
            String idempotencyKey,
            String requestHash,
            int statusCode,
            Function<Payment, String> serializer,
            Supplier<Payment> action) {
        RequestContext requestContext = RequestContextHolder.current();
        AcquireResult acquire = idempotency.tryAcquire(requestContext.tenantId(), idempotencyKey, requestHash, IDEMPOTENCY_TTL);
        switch (acquire) {
            case AcquireResult.Replay(StoredResponse storedResponse) -> {
                return new MutationOutcome.Replayed<>(storedResponse.statusCode(), storedResponse.bodyJson());
            }
            case AcquireResult.PayloadMismatch() -> throw new ProblemException(ProblemDetail.of(
                    422, "Idempotency key reused with different payload",
                    "Payload does not match previous request for Idempotency-Key",
                    "IDEMPOTENCY_PAYLOAD_MISMATCH", requestContext.correlationId()));
            case AcquireResult.InFlight() -> throw new ProblemException(ProblemDetail.of(
                    409, "Request in progress",
                    "Another request with the same Idempotency-Key is currently processing",
                    "IDEMPOTENCY_IN_FLIGHT", requestContext.correlationId()));
            case AcquireResult.Acquired() -> {
                try {
                    Payment executedPayment = action.get();
                    idempotency.complete(
                            requestContext.tenantId(),
                            idempotencyKey,
                            new StoredResponse(statusCode, serializer.apply(executedPayment), requestHash),
                            IDEMPOTENCY_TTL);
                    return new MutationOutcome.Executed<>(executedPayment);
                } catch (RuntimeException runtimeException) {
                    idempotency.abort(requestContext.tenantId(), idempotencyKey);
                    throw runtimeException;
                }
            }
        }
    }

    private static Payment unwrap(Result<Payment, PaymentError> result, String correlationId) {
        return result.fold(
                payment -> payment,
                paymentError -> {
                    throw new ProblemException(ProblemDetail.of(
                            paymentError.httpStatus(), paymentError.title(), paymentError.detail(),
                            paymentError.code(), correlationId));
                });
    }

    private static String sha256(String input) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException algorithmException) {
            throw new IllegalStateException(algorithmException);
        }
    }
}
