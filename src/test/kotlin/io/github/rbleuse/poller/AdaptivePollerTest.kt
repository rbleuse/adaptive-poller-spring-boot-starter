package io.github.rbleuse.poller

import io.github.rbleuse.poller.configuration.AdaptivePollerProperties
import io.github.rbleuse.poller.handler.PollingHandler
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.CompletableDeferred
import org.junit.jupiter.api.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

class AdaptivePollerTest {
    @Test
    fun `stop waits for the active callback and a new run can process work`() {
        val items = LinkedBlockingQueue(listOf(1, 2))
        val callbacks = LinkedBlockingQueue<Int>()
        val finishFirstCallback = CompletableDeferred<Unit>()
        val handler =
            object : PollingHandler<Int> {
                override suspend fun claim(limit: Int) = listOfNotNull(items.poll())

                override suspend fun process(item: Int) = Unit

                override suspend fun onProcessSuccess(item: Int) {
                    callbacks.add(item)
                    if (item == 1) finishFirstCallback.await()
                }
            }
        val properties = AdaptivePollerProperties(maxConcurrency = 1)
        val poller = AdaptivePoller({ handler }, properties, properties.createIdleBackoff(), properties.createErrorBackoff())

        try {
            poller.start()
            callbacks.poll(5, TimeUnit.SECONDS) shouldBe 1

            val stopped = CountDownLatch(1)
            poller.stop { stopped.countDown() }
            poller.isRunning shouldBe true
            stopped.count shouldBe 1L
            finishFirstCallback.complete(Unit)
            stopped.await(5, TimeUnit.SECONDS) shouldBe true
            poller.isRunning shouldBe false
            poller.failure shouldBe null
            poller.inFlight shouldBe 0
            callbacks.isEmpty() shouldBe true

            poller.start()
            callbacks.poll(5, TimeUnit.SECONDS) shouldBe 2
        } finally {
            poller.destroy()
        }
    }

    @Test
    fun `a failure that terminates the loop is visible until the next run`() {
        val claims = LinkedBlockingQueue<Unit>()
        val failNextClaim = AtomicBoolean(true)
        val cause = StackOverflowError("Fatal claim")
        val handler =
            object : PollingHandler<Int> {
                override suspend fun claim(limit: Int): List<Int> {
                    claims.add(Unit)
                    if (failNextClaim.getAndSet(false)) throw cause
                    return emptyList()
                }

                override suspend fun process(item: Int) = Unit
            }
        val properties = AdaptivePollerProperties()
        val poller = AdaptivePoller({ handler }, properties, properties.createIdleBackoff(), properties.createErrorBackoff())

        try {
            poller.start()
            claims.poll(5, TimeUnit.SECONDS) shouldBe Unit
            poller.stop()
            poller.isRunning shouldBe false
            poller.failure shouldBe cause

            poller.start()
            claims.poll(5, TimeUnit.SECONDS) shouldBe Unit
            poller.failure shouldBe null
        } finally {
            poller.destroy()
        }
    }
}
