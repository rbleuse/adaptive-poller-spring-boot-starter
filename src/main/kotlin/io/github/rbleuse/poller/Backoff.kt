package io.github.rbleuse.poller

import org.slf4j.LoggerFactory
import org.springframework.util.backoff.BackOff
import org.springframework.util.backoff.BackOffExecution
import java.math.MathContext

internal fun linearBackoff(
    initial: Long,
    max: Long,
    step: Long,
): BackOff =
    BackOff {
        var next = initial
        BackOffExecution {
            val current = next
            next += minOf(step, max - next)
            current
        }
    }

internal fun exponentialBackoff(
    initial: Long,
    max: Long,
    multiplier: Double,
): BackOff {
    // Keep fractional growth between steps even when rounding to milliseconds would stall it.
    val ceiling = max.toBigDecimal()
    val factor = multiplier.toBigDecimal()
    return BackOff {
        var next = initial.toBigDecimal()
        BackOffExecution {
            val current = next.toLong()
            if (next < ceiling) next = next.multiply(factor, MathContext.DECIMAL128).min(ceiling)
            current
        }
    }
}

/** A finite or broken custom policy must not permanently stop polling or create a hot loop. */
internal class BackoffSequence(
    private val policy: BackOff,
    private val fallback: Long,
) {
    private companion object {
        val logger = LoggerFactory.getLogger(Poller::class.java)
    }

    private var execution: BackOffExecution? = null

    fun reset() {
        execution = null
    }

    fun next(): Long {
        try {
            val delay = (execution ?: policy.start().also { execution = it }).nextBackOff()
            if (delay > 0) return delay
        } catch (failure: Throwable) {
            failure.rethrowIfFatal()
            logger.error("BackOff failed, using the polling interval", failure)
        }
        reset()
        return fallback
    }
}
