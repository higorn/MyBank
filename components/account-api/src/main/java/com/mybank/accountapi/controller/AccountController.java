package com.mybank.accountapi.controller;

import com.mybank.accountapi.dto.CreateAccountRequest;
import com.mybank.accountapi.dto.CreateAccountResponse;
import com.mybank.accountapi.producer.AccountCommandProducer;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/accounts")
public class AccountController {

    private static final String IDEMPOTENCY_KEY_HEADER = "X-Idempotency-Key";

    private final AccountCommandProducer accountCommandProducer;

    public AccountController(AccountCommandProducer accountCommandProducer) {
        this.accountCommandProducer = accountCommandProducer;
    }

    @PostMapping
    public ResponseEntity<CreateAccountResponse> createAccount(
            @RequestHeader(value = IDEMPOTENCY_KEY_HEADER, required = false) String idempotencyKey,
            @Valid @RequestBody CreateAccountRequest request) {
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            return ResponseEntity.badRequest().build();
        }
        CreateAccountResponse response = accountCommandProducer.sendCreateAccountCommand(idempotencyKey, request);
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(response);
    }
}
