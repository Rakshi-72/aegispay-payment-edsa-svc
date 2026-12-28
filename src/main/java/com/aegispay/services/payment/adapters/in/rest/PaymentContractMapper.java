package com.aegispay.services.payment.adapters.in.rest;

import com.aegispay.contract.payment.v1.model.MoneyDto;
import com.aegispay.contract.payment.v1.model.PaymentResponse;
import com.aegispay.contract.payment.v1.model.PaymentStatus;
import com.aegispay.sdk.core.Money;
import com.aegispay.services.payment.domain.Payment;
import com.aegispay.services.payment.domain.PaymentState;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import org.mapstruct.Mapper;
import org.mapstruct.Mapping;
import org.mapstruct.MappingConstants;

@Mapper(componentModel = MappingConstants.ComponentModel.CDI)
public interface PaymentContractMapper {

    default Money toDomainMoney(MoneyDto moneyDto) {
        return moneyDto == null ? null : Money.of(moneyDto.getAmount(), moneyDto.getCurrency());
    }

    default MoneyDto toDtoMoney(Money money) {
        if (money == null) {
            return null;
        }
        return MoneyDto.builder()
                .amount(money.amount().toPlainString())
                .currency(money.currency().getCurrencyCode())
                .build();
    }

    default OffsetDateTime toOffsetDateTime(Instant instant) {
        return instant == null ? null : OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
    }

    default PaymentStatus toStatus(PaymentState state) {
        return switch (state) {
            case PaymentState.Initiated() -> PaymentStatus.INITIATED;
            case PaymentState.Authorized _ -> PaymentStatus.AUTHORIZED;
            case PaymentState.Captured _ -> PaymentStatus.CAPTURED;
            case PaymentState.Voided _ -> PaymentStatus.VOIDED;
            case PaymentState.RefundRequested _ -> PaymentStatus.REFUNDED;
            case PaymentState.Failed _ -> PaymentStatus.FAILED;
        };
    }

    default Money capturedAmountOf(PaymentState state) {
        return switch (state) {
            case PaymentState.Captured(Money captured, int _) -> captured;
            case PaymentState.RefundRequested(Money captured, Money _, String _, int _) -> captured;
            default -> null;
        };
    }

    default Integer riskScoreOf(PaymentState state) {
        return switch (state) {
            case PaymentState.Authorized(int score) -> score;
            case PaymentState.Captured(Money _, int score) -> score;
            case PaymentState.Voided(String _, int score) -> score;
            case PaymentState.RefundRequested(Money _, Money _, String _, int score) -> score;
            case PaymentState.Failed(String _, Integer score) -> score;
            case PaymentState.Initiated() -> null;
        };
    }

    @Mapping(target = "status", expression = "java(toStatus(payment.state()))")
    @Mapping(target = "capturedAmount", expression = "java(toDtoMoney(capturedAmountOf(payment.state())))")
    @Mapping(target = "riskScore", expression = "java(riskScoreOf(payment.state()))")
    PaymentResponse toResponse(Payment payment);
}
