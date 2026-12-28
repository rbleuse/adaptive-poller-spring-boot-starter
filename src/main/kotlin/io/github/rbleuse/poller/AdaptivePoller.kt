package io.github.rbleuse.poller

import io.github.rbleuse.poller.trigger.PollingTrigger
import kotlinx.coroutines.Job
import kotlinx.coroutines.runBlocking
import org.springframework.beans.factory.DisposableBean
import org.springframework.context.SmartLifecycle

/** Separate from the lifecycle so that a handler can depend on the trigger. */
internal class PollerControl : PollingTrigger {
    @Volatile
    var current: Poller.Run<*>? = null

    override fun trigger() {
        current?.trigger()
    }
}

internal class AdaptivePoller(
    private val poller: Poller,
    private val control: PollerControl,
) : SmartLifecycle,
    DisposableBean {
    val inFlight: Int get() = control.current?.inFlight ?: 0

    var job: Job? = null
        private set

    @Synchronized
    override fun isRunning() = job?.isCompleted == false

    @Synchronized
    override fun start() {
        if (isRunning) return
        val run = poller.createRun()
        control.current = run
        job = run.start()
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
}
