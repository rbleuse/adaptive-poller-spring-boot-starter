package io.github.rbleuse.poller

import io.github.rbleuse.poller.configuration.AdaptivePollerProperties
import io.github.rbleuse.poller.handler.PollingHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.getAndUpdate
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.slf4j.MDCContext
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import org.slf4j.LoggerFactory
import org.springframework.util.backoff.BackOff
import java.util.concurrent.Executor
import kotlin.time.Duration.Companion.milliseconds

internal class Poller<T : Any>(
    private val handler: PollingHandler<T>,
    private val properties: AdaptivePollerProperties,
    idleBackoff: BackOff,
    errorBackoff: BackOff,
    private val workers: Executor,
    private val onFailure: (Throwable) -> Unit = {},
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

    val completion = Job()
    val failure: Throwable? get() = state.value.failure
    val inFlight: Int get() = properties.maxConcurrency - state.value.free

    fun trigger() = state.update { it.copy(pending = true) }

    fun stop() = state.update { it.copy(stopped = true) }

    fun start(coordinator: Executor) {
        val context = MDCContext()
        reportFailure {
            coordinator.execute {
                reportFailure { runBlocking(completion + context) { run() } }
                completion.complete()
            }
        }
    }

    // Notify Spring immediately, even if another handler is still unwinding.
    private inline fun reportFailure(block: () -> Unit) {
        try {
            block()
        } catch (cause: Throwable) {
            if (!completion.isActive) return
            if (state.getAndUpdate { it.copy(stopped = true, failure = it.failure ?: cause) }.failure != null) return
            completion.cancel()
            logger.error("Polling terminated", cause)
            onFailure(cause)
        }
    }

    suspend fun run() =
        coroutineScope {
            reportFailure {
                while (true) {
                    ensureActive()
                    val capacity = awaitClaimCapacity()
                    if (capacity.stopped) break
                    if (capacity.pending) idle.reset()
                    pollOnce(capacity.free)
                }
            }
        }

    private suspend fun CoroutineScope.pollOnce(limit: Int) {
        // Restore the coordinator MDC after each attempt, including empty and failed claims.
        withContext<Unit>(MDCContext()) {
            attempt {
                val (items, logContext) = callHandler { handler.claim(limit) to MDCContext() }
                if (Thread.interrupted()) throw InterruptedException()
                errors.reset()
                if (items.isEmpty()) return@attempt pause(idle.next())

                idle.reset()
                this@pollOnce.dispatch(items, logContext)
                if (items.size < limit) pause(interval)
            }.onFailure { failure ->
                if (failure is InterruptedException) throw failure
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
            // Spring selects the thread. A lazy child can be cancelled while still in its queue.
            val worker =
                launch(Dispatchers.Unconfined + logContext, start = CoroutineStart.LAZY) {
                    reportFailure { process(item) }
                }
            worker.invokeOnCompletion { state.update { it.copy(free = it.free + 1) } }
            try {
                workers.execute { worker.start() }
            } catch (failure: Throwable) {
                worker.cancel()
                throw failure
            }
        }
    }

    private suspend fun process(item: T) {
        val failure = attempt { callHandler { handler.process(item) } }.exceptionOrNull()
        // A non-cooperative handler can return normally after forced cancellation.
        currentCoroutineContext().ensureActive()

        attempt {
            callHandler {
                if (failure == null) handler.onProcessSuccess(item) else handler.onProcessFailure(item, failure)
            }
        }.onFailure { callback ->
            val message =
                if (failure == null) "onProcessSuccess failed after successful processing" else "onProcessFailure failed"
            logger.error(message, callback)
        }
    }
}

// Preserve the handler's original exception, including InterruptedException.
private suspend fun <R> callHandler(block: () -> R): R = runInterruptible { runCatching(block) }.getOrThrow()

/** A handler's own cancellation is recoverable while the poller is active. */
private suspend inline fun attempt(block: () -> Unit): Result<Unit> =
    runCatching(block).onFailure {
        it.rethrowIfFatal()
        currentCoroutineContext().ensureActive()
    }
