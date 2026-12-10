package com.oguztopalli.paymentledger.web;

import com.oguztopalli.paymentledger.dto.CreateTransferRequest;
import com.oguztopalli.paymentledger.dto.TransferResponse;
import com.oguztopalli.paymentledger.service.TransferService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.net.URI;
import java.util.UUID;

@RestController
@RequestMapping("/api/transfers")
@RequiredArgsConstructor
public class TransferController {

    public static final String IDEMPOTENCY_KEY_HEADER = "Idempotency-Key";
    public static final String IDEMPOTENT_REPLAYED_HEADER = "X-Idempotent-Replayed";

    private final TransferService transferService;

    @PostMapping
    public ResponseEntity<TransferResponse> createTransfer(
            @RequestHeader(name = IDEMPOTENCY_KEY_HEADER) String idempotencyKey,
            @Valid @RequestBody CreateTransferRequest request
    ) {
        TransferService.TransferExecutionResult result = transferService.executeTransfer(idempotencyKey, request);
        return ResponseEntity.status(result.httpStatus())
                .location(URI.create("/api/transfers/" + result.response().transferId()))
                .header(IDEMPOTENT_REPLAYED_HEADER, String.valueOf(result.replayed()))
                .body(result.response());
    }

    @GetMapping("/{transferId}")
    public ResponseEntity<TransferResponse> getTransfer(@PathVariable UUID transferId) {
        return ResponseEntity.ok(transferService.getTransfer(transferId));
    }
}
