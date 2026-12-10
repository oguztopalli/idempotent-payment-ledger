package com.oguztopalli.paymentledger.service;

import com.oguztopalli.paymentledger.domain.Account;
import com.oguztopalli.paymentledger.domain.AccountRepository;
import com.oguztopalli.paymentledger.domain.LedgerEntry;
import com.oguztopalli.paymentledger.domain.LedgerEntryRepository;
import com.oguztopalli.paymentledger.dto.AccountResponse;
import com.oguztopalli.paymentledger.dto.CreateAccountRequest;
import com.oguztopalli.paymentledger.dto.LedgerEntryResponse;
import com.oguztopalli.paymentledger.exception.AccountNotFoundException;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.RoundingMode;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class AccountService {

    private final AccountRepository accountRepository;
    private final LedgerEntryRepository ledgerEntryRepository;

    @Transactional
    public AccountResponse createAccount(CreateAccountRequest request) {
        Instant now = Instant.now();
        Account account = Account.builder()
                .id(UUID.randomUUID())
                .ownerName(request.ownerName().trim())
                .currency(request.currency().trim().toUpperCase(Locale.ROOT))
                .balance(request.initialBalance().setScale(4, RoundingMode.HALF_UP))
                .createdAt(now)
                .updatedAt(now)
                .build();

        Account saved = accountRepository.save(account);
        return toResponse(saved);
    }

    @Transactional(readOnly = true)
    public AccountResponse getAccount(UUID accountId) {
        Account account = accountRepository.findById(accountId)
                .orElseThrow(() -> new AccountNotFoundException(accountId));
        return toResponse(account);
    }

    @Transactional(readOnly = true)
    public List<LedgerEntryResponse> getAccountLedger(UUID accountId) {
        if (!accountRepository.existsById(accountId)) {
            throw new AccountNotFoundException(accountId);
        }
        return ledgerEntryRepository.findByAccountIdOrderByCreatedAtDesc(accountId).stream()
                .map(AccountService::toLedgerEntryResponse)
                .toList();
    }

    public static AccountResponse toResponse(Account account) {
        return new AccountResponse(
                account.getId(),
                account.getOwnerName(),
                account.getCurrency(),
                account.getBalance(),
                account.getCreatedAt(),
                account.getUpdatedAt()
        );
    }

    public static LedgerEntryResponse toLedgerEntryResponse(LedgerEntry entry) {
        return new LedgerEntryResponse(
                entry.getId(),
                entry.getTransferId(),
                entry.getAccountId(),
                entry.getEntryType(),
                entry.getAmount(),
                entry.getCurrency(),
                entry.getBalanceAfter(),
                entry.getCreatedAt()
        );
    }
}
