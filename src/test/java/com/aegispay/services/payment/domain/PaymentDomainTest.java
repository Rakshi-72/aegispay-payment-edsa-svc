package com.aegispay.services.payment.domain;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.aegispay.sdk.core.Money;
import com.aegispay.sdk.core.TenantId;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class PaymentDomainTest {

    @Test
    void enforcesValidSagaStateTransitions() {
        Instant t0 = Instant.parse("2026-12-25T10:00:00Z");
        Payment p0 = Payment.initiate("pay-1", new TenantId("merchant-01"), "cust-1", Money.of("50.00", "USD"), "ref-1", t0);

        var auth = p0.authorize(18, t0.plusSeconds(1));
        assertTrue(auth.isOk());
        Payment p1 = auth.fold(ok -> ok, _ -> null);

        var cap = p1.capture(Money.of("50.00", "USD"), t0.plusSeconds(2));
        assertTrue(cap.isOk());
        Payment p2 = cap.fold(ok -> ok, _ -> null);

        var refund = p2.requestRefund(Money.of("10.00", "USD"), "partial_return", t0.plusSeconds(3));
        assertTrue(refund.isOk());
    }

    @Test
    void rejectsOverCaptureAndCurrencyMismatchAndInvalidTransition() {
        Instant t0 = Instant.parse("2026-12-25T10:00:00Z");
        Payment p0 = Payment.initiate("pay-1", new TenantId("merchant-01"), "cust-1", Money.of("50.00", "USD"), null, t0);

        assertFalse(p0.capture(Money.of("10.00", "USD"), t0).isOk());

        Payment authorized = p0.authorize(10, t0).fold(ok -> ok, _ -> null);
        var over = authorized.capture(Money.of("55.00", "USD"), t0);
        assertFalse(over.isOk());
        assertEquals("CAPTURE_EXCEEDS_AUTHORIZED", over.fold(_ -> "", PaymentError::code));

        var eur = authorized.capture(Money.of("10.00", "EUR"), t0);
        assertEquals("CURRENCY_MISMATCH", eur.fold(_ -> "", PaymentError::code));
    }
}
