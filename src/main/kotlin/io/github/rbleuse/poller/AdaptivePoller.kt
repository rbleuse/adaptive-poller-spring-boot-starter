package io.github.rbleuse.poller

import io.github.rbleuse.poller.configuration.AdaptivePollerProperties
import io.github.rbleuse.poller.handler.PollingHandler
import io.github.rbleuse.poller.trigger.PollingTrigger
import kotlinx.coroutines.Job
import kotlinx.coroutines.runBlocking
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.DisposableBean
import org.springframework.beans.factory.getBeanProvider
import org.springframework.boot.availability.ApplicationAvailability
import org.springframework.boot.availability.AvailabilityChangeEvent
import org.springframework.boot.availability.LivenessState
import org.springframework.boot.context.event.ApplicationReadyEvent
import org.springframework.context.ApplicationContext
import org.springframework.context.ApplicationListener
import org.springframework.context.SmartLifecycle
import org.springframework.util.backoff.BackOff
import java.util.concurrent.Executor

/** Separate from the lifecycle so that a handler can depend on the trigger. */
internal class PollerControl : PollingTrigger {
    @Volatile
    var current: Poller<*>? = null

    override fun trigger() {
        current?.trigger()
    }
}

internal class AdaptivePoller(
    private val resolveHandler: () -> PollingHandler<*>,
    private val control: PollerControl,
    private val properties: AdaptivePollerProperties,
    private val idleBackoff: BackOff,
    private val errorBackoff: BackOff,
    private val coordinator: Executor,
    private val workers: Executor,
    private val context: ApplicationContext,
) : SmartLifecycle,
    DisposableBean,
    ApplicationListener<ApplicationReadyEvent> {
    private companion object {
        private val logger = LoggerFactory.getLogger(AdaptivePoller::class.java)
    }

    val inFlight: Int get() = control.current?.inFlight ?: 0

    var job: Job? = null
        private set

    @Synchronized
    override fun isRunning() = job?.isCompleted == false

    @Synchronized
    override fun start() {
        if (isRunning) return
        val run = Poller(resolveHandler(), properties, idleBackoff, errorBackoff, workers, ::publishFailure)
        control.current = run
        job = run.start(coordinator)
    }

    @Synchronized
    private fun requestStop(): Job? {
        control.current?.stop()
        return job
    }

    override fun stop() {
        val job = requestStop() ?: return
        runBlocking { job.join() }
    }

    override fun stop(callback: Runnable) {
        requestStop()?.invokeOnCompletion { callback.run() } ?: callback.run()
    }

    /** Spring can advance to destruction after the shutdown phase times out. */
    override fun destroy() {
        requestStop()?.cancel()
    }

    private fun publishFailure(cause: Throwable) {
        if (!properties.liveness.enabled) return
        try {
            AvailabilityChangeEvent.publish(context, cause, LivenessState.BROKEN)
        } catch (publication: Throwable) {
            logger.error("Could not publish poller failure", publication)
        }
    }

    override fun onApplicationEvent(event: ApplicationReadyEvent) {
        if (event.applicationContext !== context || !properties.liveness.enabled) return
        val failure = control.current?.failure ?: return
        // Boot can overwrite an early failure with CORRECT after ApplicationStartedEvent.
        if (context.getBeanProvider<ApplicationAvailability>().ifAvailable?.livenessState == LivenessState.CORRECT) {
            publishFailure(failure)
        }
    }
}
