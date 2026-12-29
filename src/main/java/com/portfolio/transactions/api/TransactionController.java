package com.portfolio.transactions.api;

import com.portfolio.transactions.domain.PaymentTransaction;
import com.portfolio.transactions.service.TransactionService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.springframework.http.HttpStatus;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

@RestController
@RequestMapping("/api/v1/transactions")
@Validated
public class TransactionController {

    private final TransactionService transactionService;

    public TransactionController(TransactionService transactionService) {
        this.transactionService = transactionService;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public TransactionResponse create(
            @RequestHeader("Idempotency-Key")
            @NotBlank
            @Size(max = 100)
            String idempotencyKey,
            @Valid @RequestBody CreateTransactionRequest request) {

        PaymentTransaction transaction =
                transactionService.create(idempotencyKey, request);

        return TransactionResponse.from(transaction);
    }

    @GetMapping("/{transactionId}")
    public TransactionResponse getById(@PathVariable UUID transactionId) {
        return TransactionResponse.from(transactionService.getById(transactionId));
    }
}
