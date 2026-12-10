package com.oguztopalli.paymentledger.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.oguztopalli.paymentledger.config.AppProperties;
import com.oguztopalli.paymentledger.domain.Account;
import com.oguztopalli.paymentledger.domain.AccountRepository;
import com.oguztopalli.paymentledger.domain.IdempotencyRecord;
import com.oguztopalli.paymentledger.domain.IdempotencyRecordRepository;
import com.oguztopalli.paymentledger.domain.IdempotencyStatus;
import com.oguztopalli.paymentledger.domain.LedgerEntryRepository;
import com.oguztopalli.paymentledger.domain.OutboxEventRepository;
import com.oguztopalli.paymentledger.domain.TransferRepository;
import com.oguztopalli.paymentledger.domain.TransferStatus;
import com.oguztopalli.paymentledger.dto.CreateTransferRequest;
import com.oguztopalli.paymentledger.dto.TransferResponse;
import com.oguztopalli.paymentledger.exception.IdempotencyConflictException;
import com.oguztopalli.paymentledger.exception.InsufficientFundsException;
import com.oguztopalli.paymentledger.exception.InvalidTransferException;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TransferServiceUnitTest {

    @Mock
    private AccountRepository accountRepository;
    @Mock
    private TransferRepository transferRepository;
    @Mock
    private LedgerEntryRepository ledgerEntryRepository;
    @Mock
    private IdempotencyRecordRepository idempotencyRecordRepository;
    @Mock
    private OutboxEventRepository outboxEventRepository;

    private RequestFingerprintService fingerprintService;
    private ObjectMapper objectMapper;
    private TransferService transferService;

    @BeforeEach
    void setUp() {
        fingerprintService = new RequestFingerprintService();
        objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        transferService = new TransferService(
                accountRepository,
                transferRepository,
                ledgerEntryRepository,
                idempotencyRecordRepository,
                outboxEventRepository,
                fingerprintService,
                objectMapper,
                new AppProperties(),
                new SimpleMeterRegistry()
        );
    }

    @Test
    void rejectsSameAccountTransferBeforeTouchingDatabase() {
        UUID id = UUID.randomUUID();
        CreateTransferRequest request = new CreateTransferRequest(id, id, new BigDecimal("10.00"), "USD", "self");

        assertThatThrownBy(() -> transferService.executeTransfer("key-1", request))
                .isInstanceOf(InvalidTransferException.class)
                .hasMessageContaining("distinct");

        verifyNoInteractions(idempotencyRecordRepository, accountRepository, transferRepository);
    }

    @Test
    void replaysStoredResponseWhenIdempotencyKeyAndHashMatch() throws Exception {
        UUID from = UUID.randomUUID();
        UUID to = UUID.randomUUID();
        UUID transferId = UUID.randomUUID();
        CreateTransferRequest request = new CreateTransferRequest(from, to, new BigDecimal("25.00"), "USD", "order-1");
        String hash = fingerprintService.fingerprint(request);

        TransferResponse stored = new TransferResponse(
                transferId, "key-replay", from, to, new BigDecimal("25.0000"),
                "USD", "order-1", TransferStatus.COMPLETED, Instant.now(), List.of()
        );

        when(idempotencyRecordRepository.tryClaimKey(eq("key-replay"), eq(hash), any(), any())).thenReturn(0);
        when(idempotencyRecordRepository.findById("key-replay")).thenReturn(Optional.of(
                IdempotencyRecord.builder()
                        .idempotencyKey("key-replay")
                        .requestHash(hash)
                        .status(IdempotencyStatus.COMPLETED)
                        .responseStatus(201)
                        .responseBody(objectMapper.writeValueAsString(stored))
                        .transferId(transferId)
                        .build()
        ));

        TransferService.TransferExecutionResult result = transferService.executeTransfer("key-replay", request);

        assertThat(result.replayed()).isTrue();
        assertThat(result.httpStatus()).isEqualTo(201);
        assertThat(result.response().transferId()).isEqualTo(transferId);
        verifyNoInteractions(accountRepository, transferRepository, ledgerEntryRepository, outboxEventRepository);
    }

    @Test
    void throwsConflictWhenSameIdempotencyKeyHasDifferentPayload() {
        UUID from = UUID.randomUUID();
        UUID to = UUID.randomUUID();
        CreateTransferRequest request = new CreateTransferRequest(from, to, new BigDecimal("99.00"), "USD", "tampered");

        when(idempotencyRecordRepository.tryClaimKey(eq("key-conflict"), any(), any(), any())).thenReturn(0);
        when(idempotencyRecordRepository.findById("key-conflict")).thenReturn(Optional.of(
                IdempotencyRecord.builder()
                        .idempotencyKey("key-conflict")
                        .requestHash("different-hash")
                        .status(IdempotencyStatus.COMPLETED)
                        .build()
        ));

        assertThatThrownBy(() -> transferService.executeTransfer("key-conflict", request))
                .isInstanceOf(IdempotencyConflictException.class);
        verifyNoInteractions(accountRepository, transferRepository, outboxEventRepository);
    }

    @Test
    void rejectsInsufficientFundsAndNeverWritesLedgerOrOutbox() {
        UUID from = UUID.randomUUID();
        UUID to = UUID.randomUUID();
        CreateTransferRequest request = new CreateTransferRequest(from, to, new BigDecimal("500.00"), "USD", "overdraft");

        when(idempotencyRecordRepository.tryClaimKey(eq("key-nsf"), any(), any(), any())).thenReturn(1);
        when(accountRepository.findAllByIdInOrderByIdAscForUpdate(any())).thenReturn(List.of(
                Account.builder().id(from).currency("USD").balance(new BigDecimal("100.0000")).build(),
                Account.builder().id(to).currency("USD").balance(new BigDecimal("0.0000")).build()
        ));

        assertThatThrownBy(() -> transferService.executeTransfer("key-nsf", request))
                .isInstanceOf(InsufficientFundsException.class);

        verifyNoInteractions(transferRepository, ledgerEntryRepository, outboxEventRepository);
    }
}
