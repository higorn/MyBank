package com.mybank.transactionapi.validation

import com.mybank.transactionapi.dto.TransactionRequest
import spock.lang.Specification

import java.math.BigDecimal
import java.util.UUID

/**
 * BDD spec for TransactionRequest validation.
 * Validates request body rules per CONTRACTS.md.
 */
class TransactionRequestValidatorSpec extends Specification {

    TransactionRequestValidator validator = new TransactionRequestValidator()

    def "valid TRANSFER request passes validation"() {
        given: "a valid TRANSFER request with fromAccountId, toAccountId, amount, type, currency"
        def fromId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
        def toId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c9")
        def request = new TransactionRequest(fromId, toId, new BigDecimal("100.50"), "TRANSFER", "USD")

        when: "validator validates the request"
        def result = validator.validate(request)

        then: "validation passes"
        result.valid
        result.errorMessage == null
    }

    def "valid DEPOSIT request passes validation"() {
        given: "a valid DEPOSIT request with toAccountId only"
        def toId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c9")
        def request = new TransactionRequest(null, toId, new BigDecimal("50.00"), "DEPOSIT", "USD")

        when: "validator validates the request"
        def result = validator.validate(request)

        then: "validation passes"
        result.valid
    }

    def "valid WITHDRAWAL request passes validation"() {
        given: "a valid WITHDRAWAL request with fromAccountId only"
        def fromId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
        def request = new TransactionRequest(fromId, null, new BigDecimal("25.00"), "WITHDRAWAL", "EUR")

        when: "validator validates the request"
        def result = validator.validate(request)

        then: "validation passes"
        result.valid
    }

    def "missing amount returns validation error"() {
        given: "a request with null amount"
        def fromId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
        def toId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c9")
        def request = new TransactionRequest(fromId, toId, null, "TRANSFER", "USD")

        when: "validator validates the request"
        def result = validator.validate(request)

        then: "validation fails"
        !result.valid
        result.errorMessage?.toLowerCase()?.contains("amount")
    }

    def "amount <= 0 returns validation error"() {
        given: "a request with amount zero"
        def fromId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
        def toId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c9")
        def request = new TransactionRequest(fromId, toId, BigDecimal.ZERO, "TRANSFER", "USD")

        when: "validator validates the request"
        def result = validator.validate(request)

        then: "validation fails"
        !result.valid
        result.errorMessage?.toLowerCase()?.contains("amount")
    }

    def "amount negative returns validation error"() {
        given: "a request with negative amount"
        def fromId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
        def toId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c9")
        def request = new TransactionRequest(fromId, toId, new BigDecimal("-10.00"), "TRANSFER", "USD")

        when: "validator validates the request"
        def result = validator.validate(request)

        then: "validation fails"
        !result.valid
    }

    def "invalid type returns validation error"() {
        given: "a request with invalid type"
        def fromId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
        def toId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c9")
        def request = new TransactionRequest(fromId, toId, new BigDecimal("100.00"), "INVALID", "USD")

        when: "validator validates the request"
        def result = validator.validate(request)

        then: "validation fails"
        !result.valid
        result.errorMessage?.toLowerCase()?.contains("type")
    }

    def "TRANSFER without fromAccountId returns validation error"() {
        given: "a TRANSFER request without fromAccountId"
        def toId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c9")
        def request = new TransactionRequest(null, toId, new BigDecimal("100.00"), "TRANSFER", "USD")

        when: "validator validates the request"
        def result = validator.validate(request)

        then: "validation fails"
        !result.valid
        result.errorMessage != null
    }

    def "TRANSFER without toAccountId returns validation error"() {
        given: "a TRANSFER request without toAccountId"
        def fromId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
        def request = new TransactionRequest(fromId, null, new BigDecimal("100.00"), "TRANSFER", "USD")

        when: "validator validates the request"
        def result = validator.validate(request)

        then: "validation fails"
        !result.valid
        result.errorMessage != null
    }

    def "DEPOSIT without toAccountId returns validation error"() {
        given: "a DEPOSIT request without toAccountId"
        def request = new TransactionRequest(null, null, new BigDecimal("100.00"), "DEPOSIT", "USD")

        when: "validator validates the request"
        def result = validator.validate(request)

        then: "validation fails"
        !result.valid
    }

    def "WITHDRAWAL without fromAccountId returns validation error"() {
        given: "a WITHDRAWAL request without fromAccountId"
        def toId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c9")
        def request = new TransactionRequest(null, toId, new BigDecimal("100.00"), "WITHDRAWAL", "USD")

        when: "validator validates the request"
        def result = validator.validate(request)

        then: "validation fails"
        !result.valid
    }

    def "missing type returns validation error"() {
        given: "a request with null type"
        def fromId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
        def toId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c9")
        def request = new TransactionRequest(fromId, toId, new BigDecimal("100.00"), null, "USD")

        when: "validator validates the request"
        def result = validator.validate(request)

        then: "validation fails"
        !result.valid
    }

    def "missing currency returns validation error"() {
        given: "a request with null or blank currency"
        def fromId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
        def toId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c9")
        def request = new TransactionRequest(fromId, toId, new BigDecimal("100.00"), "TRANSFER", null)

        when: "validator validates the request"
        def result = validator.validate(request)

        then: "validation fails"
        !result.valid
        result.errorMessage?.toLowerCase()?.contains("currency")
    }

    def "currency not 3 characters returns validation error"() {
        given: "a request with invalid currency length"
        def fromId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
        def toId = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c9")
        def request = new TransactionRequest(fromId, toId, new BigDecimal("100.00"), "TRANSFER", "US")

        when: "validator validates the request"
        def result = validator.validate(request)

        then: "validation fails"
        !result.valid
    }
}
