package io.github.rbleuse.poller.configuration

import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.util.backoff.BackOff
import org.springframework.util.backoff.BackOffExecution
import org.springframework.util.backoff.FixedBackOff
import java.math.MathContext
import java.time.Duration

/**
 * Settings bound from the `adaptive-poller` configuration prefix.
 *
 * @property enabled whether to enable the starter's auto-configuration
 * @property maxConcurrency maximum number of occupied processing slots per poller, including callbacks. Must be positive.
 * @property refillThreshold number of free slots that makes a refill eligible immediately. Must be between one and
 * [maxConcurrency] inclusive.
 * @property refillMaxWait maximum time to wait for [refillThreshold] once at least one slot is free.
 * The wait applies even when a notification is pending. Zero lets a refill proceed as soon as capacity is available.
 * @property pollInterval delay after a partial batch and fallback when a backoff policy fails, stops, or yields a
 * nonpositive delay. Must be at least one millisecond.
 * @property minWakeInterval initial part of an empty or partial wait during which notifications are grouped.
 * Zero wakes immediately. The poll deadline and shutdown always take precedence.
 * @property idleBackoff delay policy after empty claims. Work and notifications reset the idle sequence.
 * @property errorBackoff delay policy after failed claims. A successful claim resets the error sequence.
 *
 * Timing settings must be at least one millisecond unless zero is allowed. Their millisecond count must fit in a [Long].
 */
@ConfigurationProperties(AdaptivePollerProperties.PREFIX)
data class AdaptivePollerProperties(
    val enabled: Boolean = true,
    val maxConcurrency: Int = 100,
    val refillThreshold: Int = minOf(10, maxConcurrency),
    val refillMaxWait: Duration = Duration.ofMillis(100),
    val pollInterval: Duration = Duration.ofSeconds(1),
    val minWakeInterval: Duration = Duration.ZERO,
    val idleBackoff: Backoff = Backoff(),
    val errorBackoff: Backoff = Backoff(),
) {
    companion object {
        internal const val PREFIX = "adaptive-poller"
    }

    internal val refillMaxWaitMillis = refillMaxWait.checkedMillis("refill-max-wait", allowZero = true)
    internal val minWakeIntervalMillis = minWakeInterval.checkedMillis("min-wake-interval", allowZero = true)
    internal val pollIntervalMillis = pollInterval.checkedMillis("poll-interval")

    init {
        require(maxConcurrency > 0) { "max-concurrency must be positive" }
        require(refillThreshold in 1..maxConcurrency) { "refill-threshold must be in 1..max-concurrency" }
    }

    internal fun createIdleBackoff(): BackOff = idleBackoff.create("$PREFIX.idle-backoff")

    internal fun createErrorBackoff(): BackOff = errorBackoff.create("$PREFIX.error-backoff")

    /** Determines how consecutive delays change within a backoff sequence. */
    enum class Strategy {
        /** Uses [Backoff.initialInterval] as a constant delay. */
        FIXED,

        /** Adds [Backoff.increment] after each delay up to [Backoff.maxInterval]. */
        LINEAR,

        /** Multiplies the delay by [Backoff.multiplier] up to [Backoff.maxInterval]. */
        EXPONENTIAL,
    }

    /**
     * Settings for a backoff policy. Values are validated when the policy is created.
     *
     * @property type strategy for computing consecutive delays
     * @property initialInterval first delay in the sequence. Must be at least one millisecond.
     * @property maxInterval delay cap for linear and exponential strategies. Must be at least [initialInterval]
     * for either strategy.
     * @property increment linear increase per step. Must be at least one millisecond for [Strategy.LINEAR].
     * @property multiplier exponential growth factor. Must be finite and at least one for [Strategy.EXPONENTIAL].
     */
    data class Backoff(
        val type: Strategy = Strategy.EXPONENTIAL,
        val initialInterval: Duration = Duration.ofSeconds(1),
        val maxInterval: Duration = Duration.ofSeconds(10),
        val increment: Duration = Duration.ofSeconds(1),
        val multiplier: Double = 2.0,
    ) {
        internal fun create(propertyPath: String = "backoff"): BackOff {
            val initial = initialInterval.checkedMillis("$propertyPath.initial-interval")

            fun maxMillis(): Long {
                val max = maxInterval.checkedMillis("$propertyPath.max-interval")
                require(max >= initial) {
                    "$propertyPath.max-interval (${max}ms) must be >= $propertyPath.initial-interval (${initial}ms)"
                }
                return max
            }

            return when (type) {
                Strategy.FIXED -> {
                    FixedBackOff(initial, FixedBackOff.UNLIMITED_ATTEMPTS)
                }

                Strategy.EXPONENTIAL -> {
                    val ceiling = maxMillis().toBigDecimal()
                    require(multiplier.isFinite() && multiplier >= 1) { "$propertyPath.multiplier must be finite and >= 1" }
                    val factor = multiplier.toBigDecimal()
                    BackOff {
                        var next = initial.toBigDecimal()
                        BackOffExecution {
                            val current = next.toLong()
                            if (next < ceiling) {
                                next = next.multiply(factor, MathContext.DECIMAL128).min(ceiling)
                            }
                            current
                        }
                    }
                }

                Strategy.LINEAR -> {
                    val max = maxMillis()
                    val step = increment.checkedMillis("$propertyPath.increment")
                    BackOff {
                        var next = initial
                        BackOffExecution {
                            val current = next
                            next += minOf(step, max - next)
                            current
                        }
                    }
                }
            }
        }
    }
}

private fun Duration.checkedMillis(
    name: String,
    allowZero: Boolean = false,
): Long {
    if (allowZero && isZero) return 0L
    require(this >= Duration.ofMillis(1)) {
        if (allowZero) "$name must be zero or at least 1ms" else "$name must be at least 1ms"
    }
    return try {
        toMillis()
    } catch (failure: ArithmeticException) {
        throw IllegalArgumentException("$name must fit in milliseconds", failure)
    }
}
