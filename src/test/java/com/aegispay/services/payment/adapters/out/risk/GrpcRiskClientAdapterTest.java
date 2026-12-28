package com.aegispay.services.payment.adapters.out.risk;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.aegispay.contract.risk.v1.RiskDecision;
import com.aegispay.contract.risk.v1.ScorePaymentResponse;
import com.aegispay.sdk.core.Money;
import com.aegispay.sdk.core.TenantId;
import com.aegispay.sdk.resilience.FailurePolicy;
import java.util.List;
import org.junit.jupiter.api.Test;

class GrpcRiskClientAdapterTest {
    private static final TenantId TENANT = new TenantId("merchant-a");
    private static final Money AMOUNT = Money.of("50.00", "USD");

    @Test
    void mapsProtoDecisionsAndAppliesFailurePolicies() {
        var allow = GrpcRiskClientAdapter.toAssessment(ScorePaymentResponse.newBuilder()
                .setDecision(RiskDecision.RISK_DECISION_ALLOW)
                .setScore(10)
                .build());
        assertTrue(allow.allowed());
        assertEquals(10, allow.score());

        var review = GrpcRiskClientAdapter.toAssessment(ScorePaymentResponse.newBuilder()
                .setDecision(RiskDecision.RISK_DECISION_REVIEW)
                .setScore(45)
                .addAllTriggeredRuleIds(List.of("max-amount-review"))
                .build());
        assertTrue(review.allowed());
        assertTrue(review.reason().contains("max-amount-review"));

        var block = GrpcRiskClientAdapter.toAssessment(ScorePaymentResponse.newBuilder()
                .setDecision(RiskDecision.RISK_DECISION_BLOCK)
                .setScore(95)
                .addAllTriggeredRuleIds(List.of("max-amount-block"))
                .build());
        assertFalse(block.allowed());
        assertTrue(block.reason().contains("max-amount-block"));

        var failClosed = new GrpcRiskClientAdapter(null, FailurePolicy.FAIL_CLOSED)
                .onRiskUnavailable(TENANT, "p1", "c1", AMOUNT, new RuntimeException("timeout"));
        assertFalse(failClosed.allowed());
        assertEquals(100, failClosed.score());

        var softReview = new GrpcRiskClientAdapter(null, FailurePolicy.SOFT_REVIEW)
                .onRiskUnavailable(TENANT, "p2", "c1", AMOUNT, new RuntimeException("timeout"));
        assertTrue(softReview.allowed());
        assertEquals(50, softReview.score());

        var failOpen = new GrpcRiskClientAdapter(null, FailurePolicy.FAIL_OPEN)
                .onRiskUnavailable(TENANT, "p3", "c1", AMOUNT, new RuntimeException("timeout"));
        assertTrue(failOpen.allowed());
        assertEquals(0, failOpen.score());
    }
}
