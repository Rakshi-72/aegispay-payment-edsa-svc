package com.aegispay.services.payment.domain;

import com.aegispay.sdk.core.Money;
import com.aegispay.sdk.core.Result;
import com.aegispay.sdk.core.TenantId;
import java.time.Instant;
import java.util.Objects;

/**
 * Pure domain aggregate enforcing state transitions and financial invariants.
 */
public record Payment(
        String paymentId,
        TenantId tenantId,
        String customerId,
        Money amount,
        String referenceId,
        PaymentState state,
        long version,
        Instant createdAt,
        Instant updatedAt,
        int schemaVersion) {

    public Payment {
        Objects.requireNonNull(paymentId, "paymentId must not be null");
        Objects.requireNonNull(tenantId, "tenantId must not be null");
        Objects.requireNonNull(customerId, "customerId must not be null");
        Objects.requireNonNull(amount, "amount must not be null");
        Objects.requireNonNull(state, "state must not be null");
        Objects.requireNonNull(createdAt, "createdAt must not be null");
        Objects.requireNonNull(updatedAt, "updatedAt must not be null");
        if (!amount.isPositive()) {
            throw new IllegalArgumentException("Payment amount must be strictly positive");
        }
    }

    public static Payment initiate(
            String paymentId,
            TenantId tenantId,
            String customerId,
            Money amount,
            String referenceId,
            Instant now) {
        return new Payment(
                paymentId,
                tenantId,
                customerId,
                amount,
                referenceId,
                new PaymentState.Initiated(),
                0L,
                now,
                now,
                1);
    }

    public Result<Payment, PaymentError> authorize(int riskScore, Instant now) {
        return switch (state) {
            case PaymentState.Initiated() -> Result.ok(new Payment(
                    paymentId, tenantId, customerId, amount, referenceId,
                    new PaymentState.Authorized(riskScore), version + 1, createdAt, now, schemaVersion));
            default -> Result.err(new PaymentError(
                    "INVALID_PAYMENT_STATE",
                    "Invalid payment state",
                    "Cannot authorize payment in state " + state.getClass().getSimpleName(),
                    409));
        };
    }

    public Result<Payment, PaymentError> fail(String reason, Integer riskScore, Instant now) {
        return switch (state) {
            case PaymentState.Initiated(), PaymentState.Authorized _ -> Result.ok(new Payment(
                    paymentId, tenantId, customerId, amount, referenceId,
                    new PaymentState.Failed(reason, riskScore), version + 1, createdAt, now, schemaVersion));
            default -> Result.err(new PaymentError(
                    "INVALID_PAYMENT_STATE",
                    "Invalid payment state",
                    "Cannot fail payment in state " + state.getClass().getSimpleName(),
                    409));
        };
    }

    public Result<Payment, PaymentError> capture(Money captureAmount, Instant now) {
        return switch (state) {
            case PaymentState.Authorized(int riskScore) -> {
                if (!captureAmount.currency().equals(amount.currency())) {
                    yield Result.err(new PaymentError(
                            "CURRENCY_MISMATCH",
                            "Currency mismatch",
                            "Capture currency does not match payment currency",
                            422));
                }
                if (!captureAmount.isPositive() || captureAmount.amount().compareTo(amount.amount()) > 0) {
                    yield Result.err(new PaymentError(
                            "CAPTURE_EXCEEDS_AUTHORIZED",
                            "Invalid capture amount",
                            "Capture amount must be > 0 and <= authorized amount",
                            422));
                }
                yield Result.ok(new Payment(
                        paymentId, tenantId, customerId, amount, referenceId,
                        new PaymentState.Captured(captureAmount, riskScore),
                        version + 1, createdAt, now, schemaVersion));
            }
            default -> Result.err(new PaymentError(
                    "INVALID_PAYMENT_STATE",
                    "Invalid payment state",
                    "Cannot capture payment in state " + state.getClass().getSimpleName(),
                    409));
        };
    }

    public Result<Payment, PaymentError> requestRefund(Money refundAmount, String reason, Instant now) {
        return switch (state) {
            case PaymentState.Captured(Money captured, int riskScore) -> {
                if (!refundAmount.currency().equals(captured.currency())) {
                    yield Result.err(new PaymentError(
                            "CURRENCY_MISMATCH",
                            "Currency mismatch",
                            "Refund currency does not match captured currency",
                            422));
                }
                if (!refundAmount.isPositive() || refundAmount.amount().compareTo(captured.amount()) > 0) {
                    yield Result.err(new PaymentError(
                            "REFUND_EXCEEDS_CAPTURED",
                            "Invalid refund amount",
                            "Refund amount must be > 0 and <= captured amount",
                            422));
                }
                yield Result.ok(new Payment(
                        paymentId, tenantId, customerId, amount, referenceId,
                        new PaymentState.RefundRequested(captured, refundAmount, reason, riskScore),
                        version + 1, createdAt, now, schemaVersion));
            }
            default -> Result.err(new PaymentError(
                    "INVALID_PAYMENT_STATE",
                    "Invalid payment state",
                    "Cannot refund payment in state " + state.getClass().getSimpleName(),
                    409));
        };
    }
}
