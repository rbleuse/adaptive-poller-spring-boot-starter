package io.github.rbleuse.poller

import io.github.rbleuse.poller.configuration.AdaptivePollerProperties
import io.github.rbleuse.poller.handler.PollingHandler
import io.github.rbleuse.poller.trigger.PollingTrigger
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.apache.commons.logging.LogFactory
import org.springframework.beans.factory.DisposableBean
import org.springframework.context.SmartLifecycle
import org.springframework.util.backoff.BackOff

/**
 * Spring lifecycle bean that polls a work source and processes items concurrently.
 *
 * Claims are serialized and sized to the available capacity. Each item occupies one slot through
 * its completion callback. Use [PollingTrigger] to signal new work.
 *
 * @param handler reserves, processes, and acknowledges items
 * @param properties concurrency and timing settings for this poller
 * @param idleBackoff delay policy after empty claims
 * @param errorBackoff delay policy after failed claims
 */
internal class AdaptivePoller(
    private val handler: PollingHandler<*>,
    private val properties: AdaptivePollerProperties,
    private val idleBackoff: BackOff,
    private val errorBackoff: BackOff,
) : SmartLifecycle,
    DisposableBean,
    PollingTrigger {
    companion object {
        private val logger = LogFactory.getLog(AdaptivePoller::class.java)
        private val pollingContext =
            CoroutineName("adaptive-poller") +
                CoroutineExceptionHandler { _, failure ->
                    logger.error("Unhandled coroutine failure", failure)
                }
    }

    @Volatile
    private var poller: Poller<*>? = null
    private var job: Job? = null

    /** Number of occupied processing slots, including items in a completion callback. */
    internal val inFlight: Int get() = poller?.inFlight ?: 0

    /** Signals the current polling loop to check for work as described by [PollingTrigger.trigger]. */
    override fun trigger() {
        poller?.trigger()
    }

    /** Returns whether the polling job is active or still draining work after a stop request. */
    @Synchronized
    override fun isRunning() = job?.isCompleted == false

    /** Starts a new polling loop with fresh state when the previous job is absent or complete. */
    @Synchronized
    override fun start() {
        if (isRunning) return
        val next = Poller(handler, properties, idleBackoff, errorBackoff)
        val context = Dispatchers.IO.limitedParallelism(properties.maxConcurrency) + pollingContext
        poller = next
        job = CoroutineScope(context).launch { next.run() }
    }

    @Synchronized
    private fun requestStop(): Job? {
        poller?.stop()
        return job
    }

    /** Stops polling and blocks until any claim in progress and all claimed work have completed. */
    override fun stop() {
        val draining = requestStop() ?: return
        runBlocking { draining.join() }
    }

    /**
     * Requests graceful shutdown and invokes [callback] when the polling job has finished draining.
     *
     * @param callback completion action invoked immediately if there is no polling job to wait for
     */
    override fun stop(callback: Runnable) {
        requestStop()?.invokeOnCompletion { callback.run() } ?: callback.run()
    }

    /** Stops polling and cancels any unfinished polling job during bean destruction. */
    override fun destroy() {
        // Spring can proceed to destruction after the lifecycle phase timeout.
        requestStop()?.cancel()
    }
}
