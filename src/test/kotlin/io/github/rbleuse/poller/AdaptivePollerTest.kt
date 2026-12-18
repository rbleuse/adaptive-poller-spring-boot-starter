package io.github.rbleuse.poller

import io.github.rbleuse.poller.configuration.AdaptivePollerProperties
import io.github.rbleuse.poller.handler.PollingHandler
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.CompletableDeferred
import org.junit.jupiter.api.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit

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
        val poller = AdaptivePoller(handler, properties, properties.idleBackoff.create(), properties.errorBackoff.create())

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
            poller.inFlight shouldBe 0
            callbacks.isEmpty() shouldBe true

            poller.start()
            callbacks.poll(5, TimeUnit.SECONDS) shouldBe 2
        } finally {
            poller.destroy()
        }
    }
}
