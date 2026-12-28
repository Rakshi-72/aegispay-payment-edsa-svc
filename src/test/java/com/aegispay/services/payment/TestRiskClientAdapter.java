package com.aegispay.services.payment;

import com.aegispay.sdk.core.Money;
import com.aegispay.sdk.core.TenantId;
import com.aegispay.services.payment.application.PaymentPorts.RiskClientPort;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Alternative;
import java.math.BigDecimal;

@Alternative
@Priority(1)
@ApplicationScoped
public class TestRiskClientAdapter implements RiskClientPort {
    private static final BigDecimal AUTO_BLOCK_THRESHOLD = new BigDecimal("10000.00");

    @Override
    public RiskAssessment evaluate(TenantId tenantId, String paymentId, String customerId, Money amount) {
        if (amount.amount().compareTo(AUTO_BLOCK_THRESHOLD) > 0) {
            return new RiskAssessment(false, 95, "Amount exceeds default limit");
        }
        return new RiskAssessment(true, 18, "OK");
    }
}
