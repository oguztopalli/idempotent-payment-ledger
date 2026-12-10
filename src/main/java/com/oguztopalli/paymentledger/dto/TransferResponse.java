package com.oguztopalli.paymentledger.dto;

import com.oguztopalli.paymentledger.domain.TransferStatus;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record TransferResponse(
        UUID transferId,
        String idempotencyKey,
        UUID fromAccountId,
        UUID toAccountId,
        BigDecimal amount,
        String currency,
        String description,
        TransferStatus status,
        Instant createdAt,
        List<LedgerEntryResponse> ledgerEntries
) {
}
