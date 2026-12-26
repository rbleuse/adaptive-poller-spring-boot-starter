package io.github.rbleuse.poller

import io.github.rbleuse.poller.configuration.AdaptivePollerProperties
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldContain
import org.junit.jupiter.api.Test
import java.time.Duration

class AdaptivePollerPropertiesTest {
    private val defaults = AdaptivePollerProperties()

    @Test
    fun `linear and fixed policies provide fresh Spring executions`() {
        val options =
            AdaptivePollerProperties.Backoff(
                type = AdaptivePollerProperties.Strategy.LINEAR,
                maxInterval = Duration.ofMillis(2500),
            )
        val linear = options.create()
        val first = linear.start()
        List(4) { first.nextBackOff() } shouldBe listOf(1000L, 2000L, 2500L, 2500L)
        linear.start().nextBackOff() shouldBe 1000L
        val fixed = options.copy(type = AdaptivePollerProperties.Strategy.FIXED).create().start()
        List(3) { fixed.nextBackOff() } shouldBe listOf(1000L, 1000L, 1000L)
    }

    @Test
    fun `exponential backoff retains fractional growth up to the cap`() {
        val options =
            AdaptivePollerProperties.Backoff(
                initialInterval = Duration.ofMillis(1),
                maxInterval = Duration.ofMillis(10),
                multiplier = 1.5,
            )
        val backoff = options.create()
        val first = backoff.start()
        List(8) { first.nextBackOff() } shouldBe listOf(1L, 1L, 2L, 3L, 5L, 7L, 10L, 10L)
        backoff.start().nextBackOff() shouldBe 1L

        val constant = options.copy(multiplier = 1.0).create().start()
        List(3) { constant.nextBackOff() } shouldBe listOf(1L, 1L, 1L)
    }

    @Test
    fun `invalid limits and delays fail fast`() {
        shouldThrow<IllegalArgumentException> { AdaptivePollerProperties(maxConcurrency = 0) }
        shouldThrow<IllegalArgumentException> { AdaptivePollerProperties(maxConcurrency = 2, refillThreshold = 3) }
        shouldThrow<IllegalArgumentException> { defaults.copy(pollInterval = Duration.ZERO) }
        shouldThrow<IllegalArgumentException> { defaults.copy(minWakeInterval = Duration.ofNanos(-1)) }
        shouldThrow<IllegalArgumentException> { defaults.idleBackoff.copy(multiplier = 0.5).create() }
        shouldThrow<IllegalArgumentException> { defaults.errorBackoff.copy(initialInterval = Duration.ZERO).create() }
    }

    @Test
    fun `optional waits accept zero or at least one millisecond`() {
        val subMillisecond = Duration.ofNanos(999_999)
        val oneMillisecond = Duration.ofMillis(1)
        defaults.copy(refillMaxWait = Duration.ZERO).refillMaxWaitMillis shouldBe 0L
        defaults.copy(minWakeInterval = Duration.ZERO).minWakeIntervalMillis shouldBe 0L
        defaults.copy(refillMaxWait = oneMillisecond).refillMaxWaitMillis shouldBe 1L
        defaults.copy(minWakeInterval = oneMillisecond).minWakeIntervalMillis shouldBe 1L
        shouldThrow<IllegalArgumentException> { defaults.copy(refillMaxWait = subMillisecond) }
        shouldThrow<IllegalArgumentException> { defaults.copy(minWakeInterval = subMillisecond) }
    }

    @Test
    fun `an initial interval above the maximum identifies the invalid backoff`() {
        val invalid = AdaptivePollerProperties.Backoff(initialInterval = Duration.ofSeconds(30))
        val idle = shouldThrow<IllegalArgumentException> { defaults.copy(idleBackoff = invalid).createIdleBackoff() }
        val error = shouldThrow<IllegalArgumentException> { defaults.copy(errorBackoff = invalid).createErrorBackoff() }

        idle.message!! shouldContain "adaptive-poller.idle-backoff.max-interval (10000ms)"
        idle.message!! shouldContain "adaptive-poller.idle-backoff.initial-interval (30000ms)"
        error.message!! shouldContain "adaptive-poller.error-backoff.max-interval (10000ms)"
        error.message!! shouldContain "adaptive-poller.error-backoff.initial-interval (30000ms)"
    }

    @Test
    fun `durations used by the poller must fit in milliseconds`() {
        val limit = Duration.ofMillis(Long.MAX_VALUE)
        val overflow = limit.plusMillis(1)
        val backoff = defaults.idleBackoff
        val linear = backoff.copy(type = AdaptivePollerProperties.Strategy.LINEAR)
        defaults.copy(refillMaxWait = limit).refillMaxWaitMillis shouldBe Long.MAX_VALUE
        defaults.copy(pollInterval = limit).pollIntervalMillis shouldBe Long.MAX_VALUE
        val invalid =
            mapOf<String, () -> Any>(
                "refill-max-wait" to { defaults.copy(refillMaxWait = overflow) },
                "min-wake-interval" to { defaults.copy(minWakeInterval = overflow) },
                "poll-interval" to { defaults.copy(pollInterval = overflow) },
                "backoff.initial-interval" to { backoff.copy(initialInterval = overflow).create() },
                "backoff.max-interval" to { backoff.copy(maxInterval = overflow).create() },
                "backoff.increment" to { linear.copy(increment = overflow).create() },
            )
        invalid.forEach { (name, create) ->
            shouldThrow<IllegalArgumentException> { create() }.message shouldBe "$name must fit in milliseconds"
        }
    }

    @Test
    fun `fixed backoff ignores unused durations`() {
        val backoff =
            defaults.idleBackoff.copy(
                type = AdaptivePollerProperties.Strategy.FIXED,
                maxInterval = Duration.ofSeconds(Long.MAX_VALUE),
                increment = Duration.ofSeconds(Long.MAX_VALUE),
            )
        backoff.create().start().nextBackOff() shouldBe 1000L
    }
}
