package com.oguztopalli.paymentledger.exception;

import lombok.Getter;

import java.math.BigDecimal;
import java.util.UUID;

@Getter
public class InsufficientFundsException extends RuntimeException {

    private final UUID accountId;
    private final BigDecimal availableBalance;
    private final BigDecimal requestedAmount;

    public InsufficientFundsException(UUID accountId, BigDecimal availableBalance, BigDecimal requestedAmount) {
        super("Insufficient funds in account " + accountId
                + ": available=" + availableBalance.toPlainString()
                + ", requested=" + requestedAmount.toPlainString());
        this.accountId = accountId;
        this.availableBalance = availableBalance;
        this.requestedAmount = requestedAmount;
    }
}
