package io.github.rbleuse.poller

import io.github.rbleuse.poller.configuration.AdaptivePollerProperties
import io.github.rbleuse.poller.handler.PollingHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.cancel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.getAndUpdate
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.slf4j.MDCContext
import kotlinx.coroutines.withTimeoutOrNull
import org.slf4j.LoggerFactory
import org.springframework.context.ApplicationEventPublisher
import org.springframework.util.backoff.BackOff
import java.util.concurrent.Executor
import java.util.concurrent.RejectedExecutionException
import kotlin.time.Duration.Companion.milliseconds

internal data class PollerFailedEvent(
    val run: Poller.Run<*>,
    val cause: Throwable,
)

internal class Poller(
    private val resolveHandler: () -> PollingHandler<*>,
    private val properties: AdaptivePollerProperties,
    private val idleBackoff: BackOff,
    private val errorBackoff: BackOff,
    private val coordinator: Executor,
    private val workers: Executor,
    private val publisher: ApplicationEventPublisher,
) {
    private companion object {
        private val logger = LoggerFactory.getLogger(Poller::class.java)
    }

    private data class State(
        val free: Int,
        val pending: Boolean = false,
        val stopped: Boolean = false,
        val failure: Throwable? = null,
    )

    private val interval = properties.pollIntervalMillis

    fun createRun(): Run<*> = Run(resolveHandler())

    inner class Run<T : Any>(
        private val handler: PollingHandler<T>,
    ) {
        private val state = MutableStateFlow(State(properties.maxConcurrency))
        private val idle = BackoffSequence(idleBackoff, interval)
        private val errors = BackoffSequence(errorBackoff, interval)

        val failure: Throwable? get() = state.value.failure
        val inFlight: Int get() = properties.maxConcurrency - state.value.free

        fun trigger() = state.update { it.copy(pending = true) }

        fun stop() = state.update { it.copy(stopped = true) }

        fun start(): Job {
            val scope = CoroutineScope(MDCContext())
            return scope.launch(scope.dispatcher(coordinator, isCoordinator = true)) { pollLoop() }
        }

        // The coroutine dispatcher only completes rejected continuations for RejectedExecutionException.
        private fun CoroutineScope.dispatcher(
            executor: Executor,
            isCoordinator: Boolean,
        ) = Executor { task ->
            try {
                executor.execute(task)
            } catch (cause: Throwable) {
                if (!state.value.stopped && (isCoordinator || cause !is RejectedExecutionException)) fail(cause)
                throw (cause as? RejectedExecutionException ?: RejectedExecutionException(cause))
            }
        }.asCoroutineDispatcher()

        suspend fun pollLoop() =
            coroutineScope {
                reportFailure {
                    while (isActive) {
                        val capacity = awaitClaimCapacity()
                        if (capacity.stopped) break
                        if (capacity.pending) idle.reset()
                        pollOnce(capacity.free)
                    }
                }
            }

        private inline fun CoroutineScope.reportFailure(block: () -> Unit) {
            runCatching(block).onFailure { if (isActive) fail(it) }
        }

        private fun CoroutineScope.fail(cause: Throwable) {
            val previous = state.getAndUpdate { it.copy(stopped = true, failure = it.failure ?: cause) }
            if (previous.failure != null) return
            // Interrupt siblings before notifying potentially blocking Spring listeners.
            cancel()
            logger.error("Polling terminated", cause)
            try {
                publisher.publishEvent(PollerFailedEvent(this@Run, cause))
            } catch (publication: Throwable) {
                logger.error("Could not publish poller failure", publication)
            }
        }

        private suspend fun CoroutineScope.pollOnce(limit: Int) {
            // Capture the batch MDC before restoring the coordinator's context.
            val claim = runInterruptible(MDCContext()) { attempt { handler.claim(limit) to MDCContext() } }
            val (items, logContext) = claim.getOrElse { return backOff(it) }
            errors.reset()
            attempt { handleBatch(items, logContext, limit) }.onFailure { backOff(it) }
        }

        private suspend fun backOff(failure: Throwable) {
            logger.error("Polling failed, backing off before retry", failure)
            awaitStop(errors.next())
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

        private suspend fun CoroutineScope.handleBatch(
            items: List<T>,
            logContext: MDCContext,
            limit: Int,
        ) {
            if (items.isEmpty()) return pause(idle.next())
            idle.reset()
            val workerContext = dispatcher(workers, isCoordinator = false) + logContext
            // A graceful shutdown drains the entire accepted batch, even if it exceeds capacity.
            for (item in items) {
                ensureActive()
                if (state.value.free == 0) state.first { it.free > 0 }
                state.update { it.copy(free = it.free - 1) }
                launch(workerContext) {
                    this@handleBatch.reportFailure { runInterruptible { process(item) } }
                }.invokeOnCompletion { cause ->
                    state.update { it.copy(free = it.free + 1) }
                    if (cause != null && isActive) logger.warn("Worker cancelled before completion", cause)
                }
            }
            if (items.size < limit) pause(interval)
        }

        private fun CoroutineScope.process(item: T) {
            val failure = attempt { handler.process(item) }.exceptionOrNull()
            if (failure == null) {
                attempt { handler.onProcessSuccess(item) }.onFailure { logger.error("onProcessSuccess failed", it) }
            } else {
                attempt { handler.onProcessFailure(item, failure) }.onFailure { logger.error("onProcessFailure failed", it) }
            }
        }

        // A client can throw CancellationException while our job is still active, or return after we cancelled it.
        private inline fun <R> CoroutineScope.attempt(block: () -> R): Result<R> {
            val result = runCatching(block)
            ensureActive()
            return result.onFailure { it.rethrowIfFatal() }
        }
    }
}
