package io.github.rbleuse.poller

import io.github.rbleuse.poller.configuration.AdaptivePollerProperties
import io.github.rbleuse.poller.handler.PollingHandler
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.getAndUpdate
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.slf4j.MDCContext
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import org.slf4j.LoggerFactory
import org.springframework.util.backoff.BackOff
import org.springframework.util.backoff.BackOffExecution
import java.util.UUID
import kotlin.time.Duration.Companion.milliseconds

internal class Poller<T : Any>(
    private val handler: PollingHandler<T>,
    private val properties: AdaptivePollerProperties,
    idleBackoff: BackOff,
    errorBackoff: BackOff,
) {
    companion object {
        private val logger = LoggerFactory.getLogger(Poller::class.java)

        private fun Throwable.rethrowIfFatal() {
            if (this is VirtualMachineError || this is LinkageError) throw this
        }

        private suspend fun checkActive(failure: Throwable) {
            failure.rethrowIfFatal()
            currentCoroutineContext().ensureActive()
        }
    }

    private data class State(
        val free: Int,
        val pending: Boolean = false,
        val stopped: Boolean = false,
        val failure: Throwable? = null,
    )

    private val state = MutableStateFlow(State(properties.maxConcurrency))
    private val interval = properties.pollIntervalMillis
    private val idle = Delays(idleBackoff, interval)
    private val errors = Delays(errorBackoff, interval)

    val failure: Throwable? get() = state.value.failure
    val inFlight: Int get() = properties.maxConcurrency - state.value.free

    fun trigger() = state.update { it.copy(pending = true) }

    fun stop() = state.update { it.copy(stopped = true) }

    // Catch child failures that are only propagated when the polling scope exits.
    suspend fun run() =
        reportFailure {
            coroutineScope { reportFailure { poll() } }
        }

    // Keep earlier failures reported by the loop or a worker while the scope is still active.
    private inline fun reportFailure(block: () -> Unit) {
        try {
            block()
        } catch (cause: Throwable) {
            if (cause !is CancellationException) {
                state.update { it.copy(stopped = true, failure = it.failure ?: cause) }
            }
            throw cause
        }
    }

    private suspend fun CoroutineScope.poll() {
        while (true) {
            ensureActive()
            val claimState = awaitClaimCapacity()
            if (claimState.stopped) break
            if (claimState.pending) idle.reset()

            val logContext = MDCContext(mapOf("pollId" to UUID.randomUUID().toString()))
            withContext(logContext) {
                try {
                    // Isolate a handler cancelling its own scope from the long-lived dispatcher.
                    val items = coroutineScope { handler.claim(claimState.free) }
                    errors.reset()
                    if (items.isEmpty()) {
                        pause(idle.next())
                    } else {
                        idle.reset()
                        this@poll.dispatch(items, logContext)
                        if (items.size < claimState.free) pause(interval)
                    }
                } catch (failure: Throwable) {
                    checkActive(failure)
                    logger.error("Polling failed, backing off before retry", failure)
                    withTimeoutOrNull(errors.next().milliseconds) { state.first { it.stopped } }
                }
            }
        }
    }

    private suspend fun awaitClaimCapacity(): State {
        val available = state.first { it.stopped || it.free > 0 }
        if (!available.stopped && available.free < properties.refillThreshold) {
            withTimeoutOrNull(properties.refillMaxWaitMillis.milliseconds) {
                state.first { it.stopped || it.free >= properties.refillThreshold }
            }
        }
        // Only this loop consumes slots. A signal arriving after this snapshot belongs to the next claim.
        return state.getAndUpdate { it.copy(pending = false) }
    }

    private suspend fun pause(millis: Long) {
        withTimeoutOrNull(millis.milliseconds) {
            // Start the window with the pause. Further signals cannot extend it.
            if (properties.minWakeIntervalMillis > 0) {
                withTimeoutOrNull(properties.minWakeIntervalMillis.milliseconds) { state.first { it.stopped } }
            }
            state.first { it.stopped || it.pending }
        }
    }

    /**
     * Launches a worker for each claimed item, waiting for a free slot as needed.
     * Each worker holds its slot until completion, including any processing callback.
     * Workers keep the batch logging context and remain children of the polling scope.
     * The entire batch is submitted even if a stop is requested.
     */
    private suspend fun CoroutineScope.dispatch(
        items: List<T>,
        logContext: MDCContext,
    ) {
        for (item in items) {
            currentCoroutineContext().ensureActive()
            if (state.value.free == 0) state.first { it.free > 0 }
            state.update { it.copy(free = it.free - 1) }
            val worker = launch(logContext) { reportFailure { process(item) } }
            worker.invokeOnCompletion { state.update { it.copy(free = it.free + 1) } }
        }
    }

    private suspend fun process(item: T) {
        // Wait for each handler call's children and catch their failures inside this worker.
        try {
            coroutineScope { handler.process(item) }
        } catch (failure: Throwable) {
            checkActive(failure)
            try {
                coroutineScope { handler.onProcessFailure(item, failure) }
            } catch (callback: Throwable) {
                checkActive(callback)
                logger.error("onProcessFailure failed", callback)
            }
            return
        }

        currentCoroutineContext().ensureActive()
        try {
            coroutineScope { handler.onProcessSuccess(item) }
        } catch (callback: Throwable) {
            checkActive(callback)
            logger.error("onProcessSuccess failed after successful processing", callback)
        }
    }

    /** A finite or broken custom policy must not permanently stop polling or create a hot loop. */
    private class Delays(
        private val policy: BackOff,
        private val fallback: Long,
    ) {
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
}
