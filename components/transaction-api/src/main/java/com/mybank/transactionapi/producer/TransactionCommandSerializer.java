package com.mybank.transactionapi.producer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.mybank.transactionapi.dto.TransactionRequest;

import java.util.UUID;

/**
 * Serializes TransactionRequest + metadata to TransactionCommand JSON per CONTRACTS.md.
 */
public class TransactionCommandSerializer {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    /**
     * Builds TransactionCommand JSON. DEPOSIT omits fromAccountId; WITHDRAWAL omits toAccountId.
     */
    public String toJson(UUID transactionId, String idempotencyKey, TransactionRequest request)
            throws JsonProcessingException {
        ObjectNode node = OBJECT_MAPPER.createObjectNode();
        node.put("transactionId", transactionId.toString());
        node.put("idempotencyKey", idempotencyKey);
        if (request.fromAccountId() != null) {
            node.put("fromAccountId", request.fromAccountId().toString());
        }
        if (request.toAccountId() != null) {
            node.put("toAccountId", request.toAccountId().toString());
        }
        node.put("amount", request.amount());
        node.put("type", request.type());
        node.put("currency", request.currency());
        return OBJECT_MAPPER.writeValueAsString(node);
    }
}
