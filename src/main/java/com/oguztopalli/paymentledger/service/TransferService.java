package com.oguztopalli.paymentledger.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.oguztopalli.paymentledger.config.AppProperties;
import com.oguztopalli.paymentledger.domain.Account;
import com.oguztopalli.paymentledger.domain.AccountRepository;
import com.oguztopalli.paymentledger.domain.EntryType;
import com.oguztopalli.paymentledger.domain.IdempotencyRecord;
import com.oguztopalli.paymentledger.domain.IdempotencyRecordRepository;
import com.oguztopalli.paymentledger.domain.LedgerEntry;
import com.oguztopalli.paymentledger.domain.LedgerEntryRepository;
import com.oguztopalli.paymentledger.domain.OutboxEvent;
import com.oguztopalli.paymentledger.domain.OutboxEventRepository;
import com.oguztopalli.paymentledger.domain.OutboxStatus;
import com.oguztopalli.paymentledger.domain.Transfer;
import com.oguztopalli.paymentledger.domain.TransferRepository;
import com.oguztopalli.paymentledger.domain.TransferStatus;
import com.oguztopalli.paymentledger.dto.CreateTransferRequest;
import com.oguztopalli.paymentledger.dto.LedgerEntryResponse;
import com.oguztopalli.paymentledger.dto.TransferCompletedEvent;
import com.oguztopalli.paymentledger.dto.TransferResponse;
import com.oguztopalli.paymentledger.exception.AccountNotFoundException;
import com.oguztopalli.paymentledger.exception.IdempotencyConflictException;
import com.oguztopalli.paymentledger.exception.InsufficientFundsException;
import com.oguztopalli.paymentledger.exception.InvalidTransferException;
import com.oguztopalli.paymentledger.exception.TransferNotFoundException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

@Service
public class TransferService {

    private static final int MAX_IDEMPOTENCY_KEY_LENGTH = 128;

    private final AccountRepository accountRepository;
    private final TransferRepository transferRepository;
    private final LedgerEntryRepository ledgerEntryRepository;
    private final IdempotencyRecordRepository idempotencyRecordRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final RequestFingerprintService fingerprintService;
    private final ObjectMapper objectMapper;
    private final AppProperties appProperties;
    private final Counter executedCounter;
    private final Counter replayedCounter;
    private final Counter conflictCounter;

    public TransferService(
            AccountRepository accountRepository,
            TransferRepository transferRepository,
            LedgerEntryRepository ledgerEntryRepository,
            IdempotencyRecordRepository idempotencyRecordRepository,
            OutboxEventRepository outboxEventRepository,
            RequestFingerprintService fingerprintService,
            ObjectMapper objectMapper,
            AppProperties appProperties,
            MeterRegistry meterRegistry
    ) {
        this.accountRepository = accountRepository;
        this.transferRepository = transferRepository;
        this.ledgerEntryRepository = ledgerEntryRepository;
        this.idempotencyRecordRepository = idempotencyRecordRepository;
        this.outboxEventRepository = outboxEventRepository;
        this.fingerprintService = fingerprintService;
        this.objectMapper = objectMapper;
        this.appProperties = appProperties;

        String idempotencyDesc = "Transfer execution outcomes by idempotency decision";
        this.executedCounter = Counter.builder("ledger.transfers.total")
                .tag("outcome", "executed")
                .description(idempotencyDesc)
                .register(meterRegistry);
        this.replayedCounter = Counter.builder("ledger.transfers.total")
                .tag("outcome", "replayed")
                .description(idempotencyDesc)
                .register(meterRegistry);
        this.conflictCounter = Counter.builder("ledger.transfers.total")
                .tag("outcome", "conflict")
                .description(idempotencyDesc)
                .register(meterRegistry);
    }

    public record TransferExecutionResult(
            TransferResponse response,
            int httpStatus,
            boolean replayed
    ) {
    }

    @Transactional
    public TransferExecutionResult executeTransfer(String rawIdempotencyKey, CreateTransferRequest request) {
        String idempotencyKey = validateIdempotencyKey(rawIdempotencyKey);
        if (request.fromAccountId().equals(request.toAccountId())) {
            throw new InvalidTransferException("Source and destination accounts must be distinct.");
        }

        String requestHash = fingerprintService.fingerprint(request);
        Instant now = Instant.now();
        Instant expiresAt = now.plus(appProperties.getIdempotency().getTtlHours(), ChronoUnit.HOURS);

        // Atomic claim: concurrent requests with the same key block on the PK index until commit/rollback
        int claimed = idempotencyRecordRepository.tryClaimKey(idempotencyKey, requestHash, now, expiresAt);
        if (claimed == 0) {
            return handleExistingIdempotencyKey(idempotencyKey, requestHash);
        }

        // Deterministic ordered pessimistic locking prevents bidirectional A<->B deadlocks
        List<Account> lockedAccounts = accountRepository.findAllByIdInOrderByIdAscForUpdate(
                List.of(request.fromAccountId(), request.toAccountId())
        );
        Map<UUID, Account> accountMap = lockedAccounts.stream()
                .collect(Collectors.toMap(Account::getId, Function.identity()));

        Account fromAccount = accountMap.get(request.fromAccountId());
        if (fromAccount == null) {
            throw new AccountNotFoundException(request.fromAccountId());
        }
        Account toAccount = accountMap.get(request.toAccountId());
        if (toAccount == null) {
            throw new AccountNotFoundException(request.toAccountId());
        }

        String currency = request.currency().trim().toUpperCase(Locale.ROOT);
        if (!currency.equals(fromAccount.getCurrency()) || !currency.equals(toAccount.getCurrency())) {
            throw new InvalidTransferException(
                    "Currency mismatch: transfer=" + currency
                            + ", fromAccount=" + fromAccount.getCurrency()
                            + ", toAccount=" + toAccount.getCurrency()
            );
        }

        BigDecimal amount = request.amount().setScale(4, RoundingMode.HALF_UP);
        if (fromAccount.getBalance().compareTo(amount) < 0) {
            throw new InsufficientFundsException(fromAccount.getId(), fromAccount.getBalance(), amount);
        }

        // Update account balances
        fromAccount.debit(amount, now);
        toAccount.credit(amount, now);
        accountRepository.saveAll(List.of(fromAccount, toAccount));

        // Persist Transfer
        UUID transferId = UUID.randomUUID();
        String description = request.description() == null ? null : request.description().trim();
        Transfer transfer = Transfer.builder()
                .id(transferId)
                .idempotencyKey(idempotencyKey)
                .fromAccountId(fromAccount.getId())
                .toAccountId(toAccount.getId())
                .amount(amount)
                .currency(currency)
                .description(description)
                .status(TransferStatus.COMPLETED)
                .createdAt(now)
                .build();
        transferRepository.save(transfer);

        // Append immutable double-entry ledger records (DEBIT + CREDIT)
        LedgerEntry debitEntry = LedgerEntry.builder()
                .id(UUID.randomUUID())
                .transferId(transferId)
                .accountId(fromAccount.getId())
                .entryType(EntryType.DEBIT)
                .amount(amount)
                .currency(currency)
                .balanceAfter(fromAccount.getBalance())
                .createdAt(now)
                .build();

        LedgerEntry creditEntry = LedgerEntry.builder()
                .id(UUID.randomUUID())
                .transferId(transferId)
                .accountId(toAccount.getId())
                .entryType(EntryType.CREDIT)
                .amount(amount)
                .currency(currency)
                .balanceAfter(toAccount.getBalance())
                .createdAt(now)
                .build();
        ledgerEntryRepository.saveAll(List.of(debitEntry, creditEntry));

        // Write Transactional Outbox event inside the exact same DB transaction
        UUID eventId = UUID.randomUUID();
        TransferCompletedEvent eventPayload = new TransferCompletedEvent(
                eventId,
                transferId,
                idempotencyKey,
                fromAccount.getId(),
                toAccount.getId(),
                amount,
                currency,
                description,
                now
        );
        OutboxEvent outboxEvent = OutboxEvent.builder()
                .id(eventId)
                .aggregateType("TRANSFER")
                .aggregateId(transferId)
                .eventType("TRANSFER_COMPLETED")
                .topic(appProperties.getKafka().getTopics().getPaymentEvents())
                .partitionKey(fromAccount.getId().toString())
                .payload(serializeJson(eventPayload))
                .status(OutboxStatus.PENDING)
                .attempts(0)
                .createdAt(now)
                .build();
        outboxEventRepository.save(outboxEvent);

        TransferResponse response = new TransferResponse(
                transferId,
                idempotencyKey,
                fromAccount.getId(),
                toAccount.getId(),
                amount,
                currency,
                description,
                transfer.getStatus(),
                now,
                List.of(
                        AccountService.toLedgerEntryResponse(debitEntry),
                        AccountService.toLedgerEntryResponse(creditEntry)
                )
        );

        // Store serialized response in idempotency_records before committing
        int statusCode = HttpStatus.CREATED.value();
        idempotencyRecordRepository.markCompleted(
                idempotencyKey,
                statusCode,
                serializeJson(response),
                transferId,
                Instant.now()
        );

        executedCounter.increment();
        return new TransferExecutionResult(response, statusCode, false);
    }

    @Transactional(readOnly = true)
    public TransferResponse getTransfer(UUID transferId) {
        Transfer transfer = transferRepository.findById(transferId)
                .orElseThrow(() -> new TransferNotFoundException(transferId));
        List<LedgerEntryResponse> entries = ledgerEntryRepository
                .findByTransferIdOrderByEntryTypeAsc(transferId).stream()
                .map(AccountService::toLedgerEntryResponse)
                .toList();

        return new TransferResponse(
                transfer.getId(),
                transfer.getIdempotencyKey(),
                transfer.getFromAccountId(),
                transfer.getToAccountId(),
                transfer.getAmount(),
                transfer.getCurrency(),
                transfer.getDescription(),
                transfer.getStatus(),
                transfer.getCreatedAt(),
                entries
        );
    }

    private TransferExecutionResult handleExistingIdempotencyKey(String idempotencyKey, String requestHash) {
        IdempotencyRecord existing = idempotencyRecordRepository.findById(idempotencyKey)
                .orElseThrow(() -> new IllegalStateException(
                        "Idempotency record disappeared concurrently for key: " + idempotencyKey));

        if (!existing.getRequestHash().equals(requestHash)) {
            conflictCounter.increment();
            throw new IdempotencyConflictException(idempotencyKey);
        }

        TransferResponse storedResponse = deserializeTransferResponse(existing.getResponseBody());
        int storedStatus = existing.getResponseStatus() != null
                ? existing.getResponseStatus()
                : HttpStatus.CREATED.value();
        replayedCounter.increment();
        return new TransferExecutionResult(storedResponse, storedStatus, true);
    }

    private String validateIdempotencyKey(String rawKey) {
        if (rawKey == null || rawKey.isBlank()) {
            throw new InvalidTransferException("Idempotency-Key header must not be blank.");
        }
        String trimmed = rawKey.trim();
        if (trimmed.length() > MAX_IDEMPOTENCY_KEY_LENGTH) {
            throw new InvalidTransferException(
                    "Idempotency-Key header must not exceed " + MAX_IDEMPOTENCY_KEY_LENGTH + " characters.");
        }
        return trimmed;
    }

    private String serializeJson(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize JSON payload", ex);
        }
    }

    private TransferResponse deserializeTransferResponse(String json) {
        try {
            return objectMapper.readValue(json, TransferResponse.class);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to deserialize stored idempotent transfer response", ex);
        }
    }
}
