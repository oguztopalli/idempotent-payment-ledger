package com.oguztopalli.paymentledger.service;

import com.oguztopalli.paymentledger.dto.CreateTransferRequest;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Locale;

@Component
public class RequestFingerprintService {

    public String fingerprint(CreateTransferRequest request) {
        String normalizedAmount = normalizeAmount(request.amount());
        String normalizedCurrency = request.currency().trim().toUpperCase(Locale.ROOT);
        String normalizedDescription = request.description() == null ? "" : request.description().trim();

        String canonical = String.join("|",
                request.fromAccountId().toString(),
                request.toAccountId().toString(),
                normalizedAmount,
                normalizedCurrency,
                normalizedDescription
        );
        return sha256Hex(canonical);
    }

    private String normalizeAmount(BigDecimal amount) {
        BigDecimal stripped = amount.stripTrailingZeros();
        if (stripped.compareTo(BigDecimal.ZERO) == 0) {
            return "0";
        }
        return stripped.toPlainString();
    }

    private String sha256Hex(String input) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 algorithm not available", ex);
        }
    }
}
