package com.aegispay.services.payment.domain;

public record PaymentError(String code, String title, String detail, int httpStatus) {}
