package com.reef.platform.api

import com.reef.platform.infrastructure.json.JsonCodec
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class PlatformCommandParsersTest {
    @Test
    fun instrumentsRetainExplicitQuoteAndRejectInvalidSpecification() {
        assertEquals("USD", PlatformCommandParsers.instrument("""{"instrumentId":"AAPL","symbol":"AAPL"}""").quoteCurrency)
        assertEquals("CAD", PlatformCommandParsers.instrument("""{"instrumentId":"CAD-EQUITY","symbol":"CAD-EQUITY","quoteCurrency":"CAD"}""").quoteCurrency)
        for (quote in listOf("", "usd", "ZZZ", "XXX")) {
            kotlin.test.assertFailsWith<IllegalArgumentException> {
                PlatformCommandParsers.instrument("""{"instrumentId":"invalid","symbol":"invalid","quoteCurrency":"$quote"}""")
            }
        }
    }

    @Test
    fun apiV1RejectsUnknownCurrencyBeforeDurableAdmission() {
        for (quote in listOf("ZZZ", "XXX", "usd")) {
            val body = """{"commandId":"cmd","traceId":"trace","correlationId":"corr","actorId":"trader","occurredAt":"2026-10-02T01:00:00Z","orderId":"order","instrumentId":"AAPL","participantId":"participant","accountId":"account","side":"BUY","orderType":"LIMIT","quantityUnits":"10","limitPrice":"100","currency":"$quote","timeInForce":"DAY"}"""
            assertEquals("invalid quote currency: $quote", PlatformCommandParsers.validateApiV1Command("/api/v1/orders/submit", body))
        }
    }

    @Test
    fun apiV1SubmitAllowsAndRetainsHiddenLimitOrderType() {
        val body = """
            {
              "commandId":"cmd-hidden-1",
              "traceId":"trace-hidden-1",
              "causationId":"cause-hidden-1",
              "correlationId":"corr-hidden-1",
              "actorId":"trader-1",
              "occurredAt":"2026-03-14T18:00:00Z",
              "orderId":"ord-hidden-1",
              "instrumentId":"XYZ",
              "participantId":"participant-1",
              "accountId":"account-1",
              "side":"SELL",
              "orderType":"LIMIT_HIDDEN",
              "quantityUnits":"100",
              "limitPrice":"100000000000",
              "currency":"USD",
              "timeInForce":"DAY"
            }
        """.trimIndent()

        assertEquals(null, PlatformCommandParsers.validateApiV1Command("/api/v1/orders/submit", body))
        assertEquals("LIMIT_HIDDEN", PlatformCommandParsers.submitOrder(body).orderType)
    }

    @Test
    fun apiV1LifecycleMutationsRequireTargetOwnershipAndRoutingClaims() {
        val cancel = """
            {
              "commandId":"cmd-cancel-1",
              "traceId":"trace-cancel-1",
              "correlationId":"corr-cancel-1",
              "actorId":"trader-1",
              "occurredAt":"2026-03-14T18:00:00Z",
              "orderId":"ord-1",
              "reason":"test"
            }
        """.trimIndent()

        assertContains(
            PlatformCommandParsers.validateApiV1Command("/api/v1/orders/cancel", cancel).orEmpty(),
            "missing required field: runId"
        )
        assertEquals("", PlatformCommandParsers.cancelOrder("""{"scenarioRunId":"legacy-alias"}""").runId)
        assertEquals("", PlatformCommandParsers.modifyOrder("""{"scenarioRunId":"legacy-alias"}""").runId)
    }

    @Test
    fun apiV1CommandsRejectMalformedOccurredAt() {
        val body = """
            {
              "commandId":"cmd-invalid-time",
              "traceId":"trace-invalid-time",
              "correlationId":"corr-invalid-time",
              "actorId":"trader-1",
              "occurredAt":"not-a-timestamp",
              "orderId":"ord-invalid-time",
              "instrumentId":"XYZ",
              "participantId":"participant-1",
              "accountId":"account-1",
              "side":"BUY",
              "orderType":"LIMIT",
              "quantityUnits":"100",
              "limitPrice":"100000000000",
              "currency":"USD",
              "timeInForce":"DAY"
            }
        """.trimIndent()

        assertEquals(
            "invalid occurredAt: not-a-timestamp",
            PlatformCommandParsers.validateApiV1Command("/api/v1/orders/submit", body)
        )
    }

    /** Every field ends up in the log, the database and its indexes, which cannot take all that JSON can. */
    @Test
    fun apiV1RefusesTextThatCannotBeStored() {
        val fine = "x".repeat(128)
        val bad = mapOf(
            "too long" to "x".repeat(129), "zero" to "a\u0000", "line break" to "a\nb", "delete" to "a\u007f", "half a character" to "a\ud800"
        )
        val commands = mapOf(
            "submit" to mapOf("side" to "BUY", "orderType" to "LIMIT", "quantityUnits" to "1", "limitPrice" to "1", "currency" to "USD", "timeInForce" to "DAY"),
            "cancel" to mapOf("reason" to "x"),
            "modify" to mapOf("quantityUnits" to "1", "limitPrice" to "1")
        )
        val ids = listOf("commandId", "traceId", "causationId", "correlationId", "actorId", "orderId", "clientOrderId", "runId", "venueSessionId",
            "instrumentId", "participantId", "accountId", "persona")
        commands.forEach { (command, terms) ->
            val route = "/api/v1/orders/$command"
            val good = ids.associateWith { "id" } + terms + ("occurredAt" to "2026-01-01T00:00:00Z")
            fun check(fields: Map<String, String>) = PlatformCommandParsers.validateApiV1Command(route, JsonCodec.writeObject(*fields.toList().toTypedArray()))
            (ids + if (command == "cancel") listOf("reason") else emptyList()).forEach { field ->
                assertEquals(null, check(good + (field to fine)), "$command $field")
                bad.forEach { (what, value) ->
                    assertEquals("$field must be plain text of at most 128 characters", check(good + (field to value)), "$command $field: $what")
                }
            }
        }
    }

    @Test
    fun apiV1RefusesACommandPaddedToAGreatSize() {
        val body = """{"commandId":"c-1"${" ".repeat(20_000)}}"""
        assertEquals("command is longer than 16384 characters", PlatformCommandParsers.validateApiV1Command("/api/v1/orders/cancel", body))
    }

    @Test
    fun commandParsersRejectMalformedJsonPayloads() {
        assertFailsWith<IllegalArgumentException> {
            PlatformCommandParsers.submitOrder("""{"commandId":""")
        }
    }
}
