package com.oguztopalli.paymentledger.web;

import com.oguztopalli.paymentledger.dto.AccountResponse;
import com.oguztopalli.paymentledger.dto.CreateAccountRequest;
import com.oguztopalli.paymentledger.dto.LedgerEntryResponse;
import com.oguztopalli.paymentledger.service.AccountService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.net.URI;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/accounts")
@RequiredArgsConstructor
public class AccountController {

    private final AccountService accountService;

    @PostMapping
    public ResponseEntity<AccountResponse> createAccount(@Valid @RequestBody CreateAccountRequest request) {
        AccountResponse created = accountService.createAccount(request);
        return ResponseEntity.status(HttpStatus.CREATED)
                .location(URI.create("/api/accounts/" + created.id()))
                .body(created);
    }

    @GetMapping("/{accountId}")
    public ResponseEntity<AccountResponse> getAccount(@PathVariable UUID accountId) {
        return ResponseEntity.ok(accountService.getAccount(accountId));
    }

    @GetMapping("/{accountId}/ledger")
    public ResponseEntity<List<LedgerEntryResponse>> getAccountLedger(@PathVariable UUID accountId) {
        return ResponseEntity.ok(accountService.getAccountLedger(accountId));
    }
}
