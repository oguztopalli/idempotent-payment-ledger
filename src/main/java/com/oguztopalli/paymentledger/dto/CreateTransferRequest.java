package com.oguztopalli.paymentledger.dto;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.math.BigDecimal;
import java.util.UUID;

public record CreateTransferRequest(
        @NotNull(message = "fromAccountId must not be null")
        UUID fromAccountId,

        @NotNull(message = "toAccountId must not be null")
        UUID toAccountId,

        @NotNull(message = "amount must not be null")
        @DecimalMin(value = "0.0001", message = "amount must be strictly positive")
        @Digits(integer = 15, fraction = 4, message = "amount supports up to 15 integer digits and 4 decimal places")
        BigDecimal amount,

        @NotBlank(message = "currency must not be blank")
        @Pattern(regexp = "^[A-Z]{3}$", message = "currency must be a 3-letter uppercase ISO-4217 code (e.g. USD, EUR, TRY)")
        String currency,

        @Size(max = 255, message = "description must not exceed 255 characters")
        String description
) {
}
