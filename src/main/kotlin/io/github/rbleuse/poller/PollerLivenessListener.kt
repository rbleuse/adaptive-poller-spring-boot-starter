package io.github.rbleuse.poller

import org.slf4j.LoggerFactory
import org.springframework.beans.factory.getBeanProvider
import org.springframework.boot.availability.ApplicationAvailability
import org.springframework.boot.availability.AvailabilityChangeEvent
import org.springframework.boot.availability.LivenessState
import org.springframework.boot.context.event.ApplicationReadyEvent
import org.springframework.context.ApplicationContext
import org.springframework.context.event.EventListener

internal class PollerLivenessListener(
    private val context: ApplicationContext,
    private val control: PollerControl,
) {
    private companion object {
        private val logger = LoggerFactory.getLogger(PollerLivenessListener::class.java)
    }

    @EventListener
    fun onFailure(event: PollerFailedEvent) {
        if (event.run === control.current) publishBroken(event.cause)
    }

    @EventListener
    fun onReady(event: ApplicationReadyEvent) {
        if (event.applicationContext !== context) return
        val failure = control.current?.failure ?: return
        // Boot can overwrite an early failure with CORRECT after ApplicationStartedEvent.
        if (context.getBeanProvider<ApplicationAvailability>().ifAvailable?.livenessState == LivenessState.CORRECT) {
            publishBroken(failure)
        }
    }

    private fun publishBroken(cause: Throwable) {
        try {
            AvailabilityChangeEvent.publish(context, cause, LivenessState.BROKEN)
        } catch (publication: Throwable) {
            logger.error("Could not publish BROKEN liveness state", publication)
        }
    }
}
