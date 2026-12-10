package com.oguztopalli.paymentledger.service;

import com.oguztopalli.paymentledger.dto.CreateTransferRequest;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class RequestFingerprintServiceTest {

    private final RequestFingerprintService service = new RequestFingerprintService();

    @Test
    void normalizesTrailingZerosAndWhitespaceToIdenticalSha256Digest() {
        UUID from = UUID.randomUUID();
        UUID to = UUID.randomUUID();

        CreateTransferRequest r1 = new CreateTransferRequest(from, to, new BigDecimal("100.00"), "USD", " invoice #1 ");
        CreateTransferRequest r2 = new CreateTransferRequest(from, to, new BigDecimal("100"), "usd", "invoice #1");

        String hash1 = service.fingerprint(r1);
        String hash2 = service.fingerprint(r2);

        assertThat(hash1)
                .hasSize(64)
                .isEqualTo(hash2);
    }

    @Test
    void detectsAnyPayloadMutationWithDifferentDigest() {
        UUID from = UUID.randomUUID();
        UUID to = UUID.randomUUID();

        CreateTransferRequest base = new CreateTransferRequest(from, to, new BigDecimal("50.00"), "USD", "rent");
        CreateTransferRequest differentAmount = new CreateTransferRequest(from, to, new BigDecimal("50.01"), "USD", "rent");
        CreateTransferRequest differentTarget = new CreateTransferRequest(from, UUID.randomUUID(), new BigDecimal("50.00"), "USD", "rent");

        assertThat(service.fingerprint(base))
                .isNotEqualTo(service.fingerprint(differentAmount))
                .isNotEqualTo(service.fingerprint(differentTarget));
    }
}
