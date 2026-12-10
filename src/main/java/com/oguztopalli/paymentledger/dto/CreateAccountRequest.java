package com.oguztopalli.paymentledger.dto;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.math.BigDecimal;

public record CreateAccountRequest(
        @NotBlank(message = "ownerName must not be blank")
        @Size(max = 120, message = "ownerName must not exceed 120 characters")
        String ownerName,

        @NotBlank(message = "currency must not be blank")
        @Pattern(regexp = "^[A-Z]{3}$", message = "currency must be a 3-letter uppercase ISO-4217 code (e.g. USD, EUR, TRY)")
        String currency,

        @NotNull(message = "initialBalance must not be null")
        @DecimalMin(value = "0.00", message = "initialBalance must be non-negative")
        @Digits(integer = 15, fraction = 4, message = "initialBalance supports up to 15 integer digits and 4 decimal places")
        BigDecimal initialBalance
) {
}
