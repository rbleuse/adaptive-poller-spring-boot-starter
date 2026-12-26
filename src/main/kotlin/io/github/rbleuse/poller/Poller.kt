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
    }

    private data class State(
        val free: Int,
        val pending: Boolean = false,
        val stopped: Boolean = false,
        val failure: Throwable? = null,
    )

    private val state = MutableStateFlow(State(properties.maxConcurrency))
    private val interval = properties.pollIntervalMillis
    private val idle = BackoffSequence(idleBackoff, interval)
    private val errors = BackoffSequence(errorBackoff, interval)

    val failure: Throwable? get() = state.value.failure
    val inFlight: Int get() = properties.maxConcurrency - state.value.free

    fun trigger() = state.update { it.copy(pending = true) }

    fun stop() = state.update { it.copy(stopped = true) }

    // Catch child failures that are only propagated when the polling scope exits.
    suspend fun run() = reportFailure { coroutineScope { poll() } }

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

    private suspend fun CoroutineScope.poll() =
        reportFailure {
            while (true) {
                ensureActive()
                val capacity = awaitClaimCapacity()
                if (capacity.stopped) break
                if (capacity.pending) idle.reset()
                pollOnce(capacity.free)
            }
        }

    private suspend fun CoroutineScope.pollOnce(limit: Int) {
        val logContext = MDCContext(mapOf("pollId" to UUID.randomUUID().toString()))
        withContext<Unit>(logContext) {
            attempt {
                // A handler can cancel its own scope without cancelling the poller.
                val items = coroutineScope { handler.claim(limit) }
                errors.reset()
                if (items.isEmpty()) return@attempt pause(idle.next())

                idle.reset()
                this@pollOnce.dispatch(items, logContext)
                if (items.size < limit) pause(interval)
            }.onFailure { failure ->
                logger.error("Polling failed, backing off before retry", failure)
                awaitStop(errors.next())
            }
        }
    }

    private suspend fun awaitClaimCapacity(): State {
        var available = state.value
        if (!available.stopped && available.free == 0) {
            available = state.first { it.stopped || it.free > 0 }
        }
        if (!available.stopped && available.free < properties.refillThreshold) {
            withTimeoutOrNull(properties.refillMaxWaitMillis.milliseconds) {
                state.first { it.stopped || it.free >= properties.refillThreshold }
            }
        }
        // Only this loop consumes slots. A signal arriving after this snapshot belongs to the next claim.
        val snapshot = state.value
        return if (snapshot.pending) state.getAndUpdate { it.copy(pending = false) } else snapshot
    }

    private suspend fun awaitStop(millis: Long) {
        withTimeoutOrNull(millis.milliseconds) { state.first { it.stopped } }
    }

    private suspend fun pause(millis: Long) {
        withTimeoutOrNull(millis.milliseconds) {
            // Start the window with the pause. Further signals cannot extend it.
            if (properties.minWakeIntervalMillis > 0) awaitStop(properties.minWakeIntervalMillis)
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
        val failure = attempt { coroutineScope { handler.process(item) } }.exceptionOrNull()
        // A non-cooperative handler can return normally after forced cancellation.
        currentCoroutineContext().ensureActive()

        attempt {
            coroutineScope {
                if (failure == null) handler.onProcessSuccess(item) else handler.onProcessFailure(item, failure)
            }
        }.onFailure { callback ->
            val message =
                if (failure == null) "onProcessSuccess failed after successful processing" else "onProcessFailure failed"
            logger.error(message, callback)
        }
    }
}

/** Only recover while the caller is active. Cancellation of a handler's own scope is local. */
private suspend inline fun attempt(block: () -> Unit): Result<Unit> =
    runCatching(block).onFailure {
        it.rethrowIfFatal()
        currentCoroutineContext().ensureActive()
    }
