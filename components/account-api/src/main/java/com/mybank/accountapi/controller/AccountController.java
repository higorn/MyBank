package com.mybank.accountapi.controller;

import com.mybank.accountapi.dto.CloseAccountResponse;
import com.mybank.accountapi.dto.CreateAccountRequest;
import com.mybank.accountapi.dto.CreateAccountResponse;
import com.mybank.accountapi.dto.UpdateAccountRequest;
import com.mybank.accountapi.dto.UpdateAccountResponse;
import com.mybank.accountapi.producer.AccountCommandProducer;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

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

    @PutMapping("/{id}")
    public ResponseEntity<UpdateAccountResponse> updateAccount(
            @RequestHeader(value = IDEMPOTENCY_KEY_HEADER, required = false) String idempotencyKey,
            @PathVariable UUID id,
            @Valid @RequestBody UpdateAccountRequest request) {
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            return ResponseEntity.badRequest().build();
        }
        UpdateAccountResponse response = accountCommandProducer.sendUpdateAccountCommand(idempotencyKey, id, request);
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(response);
    }

    @DeleteMapping("/{id}")
    public ResponseEntity<CloseAccountResponse> closeAccount(
            @RequestHeader(value = IDEMPOTENCY_KEY_HEADER, required = false) String idempotencyKey,
            @PathVariable UUID id) {
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            return ResponseEntity.badRequest().build();
        }
        CloseAccountResponse response = accountCommandProducer.sendCloseAccountCommand(idempotencyKey, id);
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(response);
    }
}
