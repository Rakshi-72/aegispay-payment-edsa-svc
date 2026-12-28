package com.aegispay.services.payment.adapters.in.rest;

import com.aegispay.contract.payment.v2.api.PaymentsV2Api;
import com.aegispay.contract.payment.v2.model.CreatePaymentV2Request;
import com.aegispay.contract.payment.v2.model.MoneyV2Dto;
import com.aegispay.contract.payment.v2.model.PaymentStatusV2;
import com.aegispay.contract.payment.v2.model.PaymentV2Response;
import com.aegispay.sdk.core.Money;
import com.aegispay.sdk.ext.runtime.WithRequestContext;
import com.aegispay.services.payment.application.PaymentOrchestrator;
import com.aegispay.services.payment.application.PaymentOrchestrator.MutationOutcome;
import com.aegispay.services.payment.domain.Payment;
import com.aegispay.services.payment.domain.PaymentState;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.smallrye.common.annotation.RunOnVirtualThread;
import jakarta.annotation.security.RolesAllowed;
import jakarta.inject.Inject;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import java.time.ZoneOffset;

@Path("/v2/payments")
@WithRequestContext
@RunOnVirtualThread
public class PaymentV2RestResource implements PaymentsV2Api {

    private final PaymentOrchestrator orchestrator;
    private final ObjectMapper objectMapper;

    @Inject
    public PaymentV2RestResource(PaymentOrchestrator orchestrator, ObjectMapper objectMapper) {
        this.orchestrator = orchestrator;
        this.objectMapper = objectMapper;
    }

    @Override
    @RolesAllowed("payment:write")
    public Response createPaymentV2(
            String idempotencyKey,
            CreatePaymentV2Request request,
            String xCorrelationId) {
        Money amount = Money.of(request.getAmount().getAmount(), request.getAmount().getCurrency());
        MutationOutcome<Payment> outcome = orchestrator.createAndAuthorize(
                idempotencyKey,
                request.getCustomerId(),
                amount,
                request.getMerchantOrderId(),
                this::toJson);
        return switch (outcome) {
            case MutationOutcome.Executed(Payment payment) ->
                    Response.status(201).entity(toV2Response(payment)).build();
            case MutationOutcome.Replayed(int statusCode, String bodyJson) -> Response.status(statusCode)
                    .type(MediaType.APPLICATION_JSON_TYPE)
                    .header("X-Idempotent-Replayed", "true")
                    .entity(bodyJson)
                    .build();
        };
    }

    @Override
    @RolesAllowed("payment:read")
    public Response getPaymentV2(String paymentId, String xCorrelationId) {
        return Response.ok(toV2Response(orchestrator.getPayment(paymentId))).build();
    }

    private PaymentV2Response toV2Response(Payment payment) {
        PaymentStatusV2 status = switch (payment.state()) {
            case PaymentState.Initiated() -> PaymentStatusV2.INITIATED;
            case PaymentState.Authorized _ -> PaymentStatusV2.AUTHORIZED;
            case PaymentState.Captured _ -> PaymentStatusV2.CAPTURED;
            case PaymentState.Voided _ -> PaymentStatusV2.VOIDED;
            case PaymentState.RefundRequested _ -> PaymentStatusV2.REFUNDED;
            case PaymentState.Failed _ -> PaymentStatusV2.FAILED;
        };
        Money capturedAmount = switch (payment.state()) {
            case PaymentState.Captured(Money captured, _) -> captured;
            case PaymentState.RefundRequested(Money captured, _, _, _) -> captured;
            default -> null;
        };
        Integer riskScore = switch (payment.state()) {
            case PaymentState.Authorized(int score) -> score;
            case PaymentState.Captured(_, int score) -> score;
            case PaymentState.Voided(_, int score) -> score;
            case PaymentState.RefundRequested(_, _, _, int score) -> score;
            case PaymentState.Failed(_, Integer score) -> score;
            case PaymentState.Initiated() -> null;
        };
        String riskDecision = riskScore == null
                ? null
                : (riskScore >= 80 ? "BLOCK" : (riskScore >= 40 ? "REVIEW" : "ALLOW"));

        return PaymentV2Response.builder()
                .paymentId(payment.paymentId())
                .status(status)
                .amount(toMoneyDto(payment.amount()))
                .capturedAmount(capturedAmount == null ? null : toMoneyDto(capturedAmount))
                .customerId(payment.customerId())
                .merchantOrderId(payment.referenceId())
                .riskScore(riskScore)
                .riskDecision(riskDecision)
                .createdAt(payment.createdAt().atOffset(ZoneOffset.UTC))
                .updatedAt(payment.updatedAt().atOffset(ZoneOffset.UTC))
                .schemaVersion(2)
                .build();
    }

    private static MoneyV2Dto toMoneyDto(Money money) {
        return MoneyV2Dto.builder()
                .amount(money.amount().toPlainString())
                .currency(money.currency().getCurrencyCode())
                .build();
    }

    private String toJson(Payment payment) {
        try {
            return objectMapper.writeValueAsString(toV2Response(payment));
        } catch (JsonProcessingException jsonException) {
            throw new IllegalStateException("Failed to serialize PaymentV2Response", jsonException);
        }
    }
}
