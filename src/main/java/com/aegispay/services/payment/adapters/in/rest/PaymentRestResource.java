package com.aegispay.services.payment.adapters.in.rest;

import com.aegispay.contract.payment.v1.api.PaymentsApi;
import com.aegispay.contract.payment.v1.model.CapturePaymentRequest;
import com.aegispay.contract.payment.v1.model.CreatePaymentRequest;
import com.aegispay.contract.payment.v1.model.PaymentResponse;
import com.aegispay.contract.payment.v1.model.RefundPaymentRequest;
import com.aegispay.sdk.ext.runtime.WithRequestContext;
import com.aegispay.services.payment.application.PaymentOrchestrator;
import com.aegispay.services.payment.application.PaymentOrchestrator.MutationOutcome;
import com.aegispay.services.payment.domain.Payment;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.smallrye.common.annotation.RunOnVirtualThread;
import jakarta.annotation.security.RolesAllowed;
import jakarta.inject.Inject;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

@Path("/v1/payments")
@WithRequestContext
@RunOnVirtualThread
public class PaymentRestResource implements PaymentsApi {

    private final PaymentOrchestrator orchestrator;
    private final PaymentContractMapper mapper;
    private final ObjectMapper objectMapper;

    @Inject
    public PaymentRestResource(
            PaymentOrchestrator orchestrator,
            PaymentContractMapper mapper,
            ObjectMapper objectMapper) {
        this.orchestrator = orchestrator;
        this.mapper = mapper;
        this.objectMapper = objectMapper;
    }

    @Override
    @RolesAllowed("payment:write")
    public Response createPayment(
            String idempotencyKey,
            CreatePaymentRequest createPaymentRequest,
            String xCorrelationId) {
        MutationOutcome<Payment> outcome = orchestrator.createAndAuthorize(
                idempotencyKey,
                createPaymentRequest.getCustomerId(),
                mapper.toDomainMoney(createPaymentRequest.getAmount()),
                createPaymentRequest.getReferenceId(),
                this::toJson);
        return toHttpResponse(outcome, 201);
    }

    @Override
    @RolesAllowed("payment:read")
    public Response getPayment(String paymentId, String xCorrelationId) {
        PaymentResponse paymentResponse = mapper.toResponse(orchestrator.getPayment(paymentId));
        return Response.ok(paymentResponse).build();
    }

    @Override
    @RolesAllowed("payment:write")
    public Response capturePayment(
            String paymentId,
            String idempotencyKey,
            CapturePaymentRequest capturePaymentRequest,
            String xCorrelationId) {
        MutationOutcome<Payment> outcome = orchestrator.capture(
                paymentId,
                idempotencyKey,
                mapper.toDomainMoney(capturePaymentRequest.getAmount()),
                this::toJson);
        return toHttpResponse(outcome, 200);
    }

    @Override
    @RolesAllowed("payment:write")
    public Response refundPayment(
            String paymentId,
            String idempotencyKey,
            RefundPaymentRequest refundPaymentRequest,
            String xCorrelationId) {
        MutationOutcome<Payment> outcome = orchestrator.refund(
                paymentId,
                idempotencyKey,
                mapper.toDomainMoney(refundPaymentRequest.getAmount()),
                refundPaymentRequest.getReason(),
                this::toJson);
        return toHttpResponse(outcome, 202);
    }

    private Response toHttpResponse(MutationOutcome<Payment> outcome, int defaultStatus) {
        return switch (outcome) {
            case MutationOutcome.Executed(Payment payment) ->
                    Response.status(defaultStatus).entity(mapper.toResponse(payment)).build();
            case MutationOutcome.Replayed(int statusCode, String bodyJson) -> Response.status(statusCode)
                    .type(MediaType.APPLICATION_JSON_TYPE)
                    .header("X-Idempotent-Replayed", "true")
                    .entity(bodyJson)
                    .build();
        };
    }

    private String toJson(Payment payment) {
        try {
            return objectMapper.writeValueAsString(mapper.toResponse(payment));
        } catch (JsonProcessingException jsonException) {
            throw new IllegalStateException("Failed to serialize PaymentResponse", jsonException);
        }
    }
}
