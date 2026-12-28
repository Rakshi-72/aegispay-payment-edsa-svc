package com.aegispay.services.payment.adapters.out.risk;

import com.aegispay.contract.risk.v1.DecimalMoney;
import com.aegispay.contract.risk.v1.RiskScoringService;
import com.aegispay.contract.risk.v1.ScorePaymentRequest;
import com.aegispay.contract.risk.v1.ScorePaymentResponse;
import com.aegispay.sdk.context.RequestContextHolder;
import com.aegispay.sdk.core.Money;
import com.aegispay.sdk.core.TenantId;
import com.aegispay.sdk.resilience.FailurePolicy;
import com.aegispay.services.payment.application.PaymentPorts.RiskClientPort;
import io.quarkus.grpc.GrpcClient;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.eclipse.microprofile.faulttolerance.Bulkhead;
import org.eclipse.microprofile.faulttolerance.CircuitBreaker;
import org.eclipse.microprofile.faulttolerance.Fallback;
import org.eclipse.microprofile.faulttolerance.Timeout;
import org.jboss.logging.Logger;

@ApplicationScoped
public class GrpcRiskClientAdapter implements RiskClientPort {
    private static final Logger LOG = Logger.getLogger(GrpcRiskClientAdapter.class);
    private static final Duration CALL_DEADLINE = Duration.ofMillis(200);

    private final RiskScoringService riskClient;
    private final FailurePolicy failurePolicy;

    @Inject
    public GrpcRiskClientAdapter(
            @GrpcClient("risk-scoring") RiskScoringService riskClient,
            @ConfigProperty(name = "aegis.risk.failure-policy", defaultValue = "SOFT_REVIEW")
            FailurePolicy failurePolicy) {
        this.riskClient = riskClient;
        this.failurePolicy = failurePolicy;
    }

    @Override
    @Timeout(value = 200, unit = ChronoUnit.MILLIS)
    @CircuitBreaker(requestVolumeThreshold = 10, failureRatio = 0.5, delay = 5000)
    @Bulkhead(32)
    @Fallback(fallbackMethod = "onRiskUnavailable")
    public RiskAssessment evaluate(TenantId tenantId, String paymentId, String customerId, Money amount) {
        String correlationId = RequestContextHolder.currentOptional()
                .map(requestContext -> requestContext.correlationId())
                .orElse(paymentId);

        ScorePaymentRequest request = ScorePaymentRequest.newBuilder()
                .setTenantId(tenantId.value())
                .setPaymentId(paymentId)
                .setCustomerId(customerId)
                .setAmount(DecimalMoney.newBuilder()
                        .setAmount(amount.amount().toPlainString())
                        .setCurrency(amount.currency().getCurrencyCode())
                        .build())
                .setVelocityKey(customerId)
                .setCorrelationId(correlationId)
                .build();

        ScorePaymentResponse response = riskClient.scorePayment(request)
                .await().atMost(CALL_DEADLINE);
        return toAssessment(response);
    }

    RiskAssessment onRiskUnavailable(
            TenantId tenantId,
            String paymentId,
            String customerId,
            Money amount,
            Throwable cause) {
        LOG.warnf(cause, "Risk gRPC unavailable for paymentId=%s; applying policy=%s", paymentId, failurePolicy);
        return switch (failurePolicy) {
            case FAIL_CLOSED -> new RiskAssessment(false, 100, "Risk service unavailable (fail-closed)");
            case SOFT_REVIEW -> new RiskAssessment(true, 50, "Risk service unavailable; flagged for review");
            case FAIL_OPEN -> new RiskAssessment(true, 0, "Risk service unavailable (fail-open)");
        };
    }

    static RiskAssessment toAssessment(ScorePaymentResponse response) {
        String triggeredRulesSummary = response.getTriggeredRuleIdsList().isEmpty()
                ? "OK"
                : String.join(",", response.getTriggeredRuleIdsList());
        return switch (response.getDecision()) {
            case RISK_DECISION_ALLOW -> new RiskAssessment(true, response.getScore(), triggeredRulesSummary);
            case RISK_DECISION_REVIEW ->
                    new RiskAssessment(true, response.getScore(), "Flagged for manual review: " + triggeredRulesSummary);
            case RISK_DECISION_BLOCK, RISK_DECISION_UNSPECIFIED, UNRECOGNIZED ->
                    new RiskAssessment(false, response.getScore(), "Blocked by risk rules: " + triggeredRulesSummary);
        };
    }
}
