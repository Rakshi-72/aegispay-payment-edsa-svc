package com.aegispay.services.payment.domain;

import com.aegispay.sdk.core.Money;

/**
 * Exhaustive Saga state machine for a payment aggregate. Pure Java 25, zero framework imports.
 */
public sealed interface PaymentState
        permits PaymentState.Initiated,
                PaymentState.Authorized,
                PaymentState.Captured,
                PaymentState.Voided,
                PaymentState.RefundRequested,
                PaymentState.Failed {

    record Initiated() implements PaymentState {}

    record Authorized(int riskScore) implements PaymentState {}

    record Captured(Money capturedAmount, int riskScore) implements PaymentState {}

    record Voided(String reason, int riskScore) implements PaymentState {}

    record RefundRequested(Money capturedAmount, Money refundedAmount, String reason, int riskScore)
            implements PaymentState {}

    record Failed(String reason, Integer riskScore) implements PaymentState {}
}
