package com.mybank.accountapi.controller

import com.fasterxml.jackson.databind.ObjectMapper
import com.mybank.accountapi.AccountApiApplication
import com.mybank.accountapi.dto.CreateAccountRequest
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.http.MediaType
import org.springframework.kafka.test.context.EmbeddedKafka
import org.springframework.test.context.ActiveProfiles
import org.springframework.test.context.ContextConfiguration
import org.springframework.test.web.servlet.MockMvc
import spock.lang.Specification

import java.util.UUID

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status

/**
 * BDD spec for POST /accounts controller.
 * Uses @EmbeddedKafka (no Mockito) for Java 23 compatibility.
 */
@EmbeddedKafka(partitions = 1)
@SpringBootTest(classes = [AccountApiApplication])
@AutoConfigureMockMvc
@ActiveProfiles("test")
@ContextConfiguration  // Workaround: Spock 2.3 + Spring Boot 3 - context won't start without this (spockframework/spock#1539)
class AccountControllerSpec extends Specification {

    @Autowired
    MockMvc mockMvc

    @Autowired
    ObjectMapper objectMapper

    def "POST /accounts with valid body and X-Idempotency-Key returns 202 and commandId"() {
        given: "a valid CreateAccountRequest"
        def request = new CreateAccountRequest(
                UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c8"),
                "CHECKING",
                "USD"
        )

        when: "POST /accounts with X-Idempotency-Key header"
        def result = mockMvc.perform(post("/accounts")
                .header("X-Idempotency-Key", "550e8400-e29b-41d4-a716-446655440000")
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(request)))

        then: "response is 202 Accepted with commandId"
        result.andExpect(status().isAccepted())
        result.andExpect(jsonPath('$.commandId').value("550e8400-e29b-41d4-a716-446655440000"))
    }

    def "POST /accounts without X-Idempotency-Key returns 400"() {
        given: "a valid CreateAccountRequest"
        def request = new CreateAccountRequest(
                UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c8"),
                "CHECKING",
                "USD"
        )

        when: "POST /accounts without idempotency header"
        def result = mockMvc.perform(post("/accounts")
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(request)))

        then: "response is 400 Bad Request"
        result.andExpect(status().isBadRequest())
    }

    def "POST /accounts with invalid body returns 400"() {
        given: "invalid JSON with invalid customerId format"
        def invalidJson = '{"customerId":"invalid-uuid","type":"CHECKING","currency":"USD"}'

        when: "POST /accounts with invalid body"
        def result = mockMvc.perform(post("/accounts")
                .header("X-Idempotency-Key", "550e8400-e29b-41d4-a716-446655440000")
                .contentType(MediaType.APPLICATION_JSON)
                .content(invalidJson))

        then: "response is 400 Bad Request"
        result.andExpect(status().isBadRequest())
    }

    def "POST /accounts with missing customerId returns 400"() {
        given: "JSON without customerId"
        def json = '{"type":"CHECKING","currency":"USD"}'

        when: "POST /accounts"
        def result = mockMvc.perform(post("/accounts")
                .header("X-Idempotency-Key", "550e8400-e29b-41d4-a716-446655440000")
                .contentType(MediaType.APPLICATION_JSON)
                .content(json))

        then: "response is 400 Bad Request"
        result.andExpect(status().isBadRequest())
    }

    def "POST /accounts with invalid currency returns 400"() {
        given: "JSON with invalid currency (not 3 chars)"
        def json = '{"customerId":"6ba7b810-9dad-11d1-80b4-00c04fd430c8","type":"CHECKING","currency":"INVALID"}'

        when: "POST /accounts"
        def result = mockMvc.perform(post("/accounts")
                .header("X-Idempotency-Key", "550e8400-e29b-41d4-a716-446655440000")
                .contentType(MediaType.APPLICATION_JSON)
                .content(json))

        then: "response is 400 Bad Request"
        result.andExpect(status().isBadRequest())
    }

    def "PUT /accounts/{id} with valid body and X-Idempotency-Key returns 202 and commandId"() {
        given: "a valid UpdateAccountRequest with status FROZEN"
        def accountId = "6ba7b810-9dad-11d1-80b4-00c04fd430c9"
        def requestBody = '{"status":"FROZEN"}'

        when: "PUT /accounts/{id} with X-Idempotency-Key header"
        def result = mockMvc.perform(put("/accounts/${accountId}")
                .header("X-Idempotency-Key", "550e8400-e29b-41d4-a716-446655440001")
                .contentType(MediaType.APPLICATION_JSON)
                .content(requestBody))

        then: "response is 202 Accepted with commandId"
        result.andExpect(status().isAccepted())
        result.andExpect(jsonPath('$.commandId').value("550e8400-e29b-41d4-a716-446655440001"))
    }

    def "PUT /accounts/{id} without X-Idempotency-Key returns 400"() {
        given: "a valid account ID"
        def accountId = "6ba7b810-9dad-11d1-80b4-00c04fd430c9"
        def requestBody = '{"status":"FROZEN"}'

        when: "PUT /accounts/{id} without idempotency header"
        def result = mockMvc.perform(put("/accounts/${accountId}")
                .contentType(MediaType.APPLICATION_JSON)
                .content(requestBody))

        then: "response is 400 Bad Request"
        result.andExpect(status().isBadRequest())
    }

    def "PUT /accounts/{id} with invalid accountId format returns 400"() {
        given: "invalid account ID format"
        def invalidAccountId = "not-a-uuid"
        def requestBody = '{"status":"FROZEN"}'

        when: "PUT /accounts/{id} with invalid UUID"
        def result = mockMvc.perform(put("/accounts/${invalidAccountId}")
                .header("X-Idempotency-Key", "550e8400-e29b-41d4-a716-446655440001")
                .contentType(MediaType.APPLICATION_JSON)
                .content(requestBody))

        then: "response is 400 Bad Request"
        result.andExpect(status().isBadRequest())
    }

    def "DELETE /accounts/{id} with X-Idempotency-Key returns 202 and commandId"() {
        given: "a valid account ID"
        def accountId = "6ba7b810-9dad-11d1-80b4-00c04fd430c9"

        when: "DELETE /accounts/{id} with X-Idempotency-Key header"
        def result = mockMvc.perform(delete("/accounts/${accountId}")
                .header("X-Idempotency-Key", "550e8400-e29b-41d4-a716-446655440002"))

        then: "response is 202 Accepted with commandId"
        result.andExpect(status().isAccepted())
        result.andExpect(jsonPath('$.commandId').value("550e8400-e29b-41d4-a716-446655440002"))
    }

    def "DELETE /accounts/{id} without X-Idempotency-Key returns 400"() {
        given: "a valid account ID"
        def accountId = "6ba7b810-9dad-11d1-80b4-00c04fd430c9"

        when: "DELETE /accounts/{id} without idempotency header"
        def result = mockMvc.perform(delete("/accounts/${accountId}"))

        then: "response is 400 Bad Request"
        result.andExpect(status().isBadRequest())
    }
}
