package io.github.rbleuse.poller

import io.github.rbleuse.poller.configuration.AdaptivePollerProperties
import io.github.rbleuse.poller.handler.PollingHandler
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.withContext
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.util.concurrent.CountDownLatch
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

class AdaptivePollerTest {
    private val control = PollerControl()

    private fun createPoller(
        handler: PollingHandler<Int>,
        properties: AdaptivePollerProperties = AdaptivePollerProperties(),
    ) = AdaptivePoller({ handler }, control, properties, properties.createIdleBackoff(), properties.createErrorBackoff())

    @ParameterizedTest
    @ValueSource(booleans = [true, false])
    fun `fatal claim or worker failure is visible while a sibling is still cancelling`(failInWorker: Boolean) {
        val started = CompletableDeferred<Unit>()
        val cancelling = CountDownLatch(1)
        val finish = CompletableDeferred<Unit>()
        val cause = InternalError("fatal polling error")
        val handler =
            object : PollingHandler<Int> {
                override suspend fun claim(limit: Int): List<Int> {
                    if (limit == 2) return listOf(1, 2)
                    check(!failInWorker) { "Unexpected claim after worker failure" }
                    throw cause
                }

                override suspend fun process(item: Int) {
                    if (item == 2) {
                        started.await()
                        if (failInWorker) throw cause
                        return
                    }
                    try {
                        started.complete(Unit)
                        awaitCancellation()
                    } finally {
                        cancelling.countDown()
                        withContext(NonCancellable) { finish.await() }
                    }
                }
            }
        val properties = AdaptivePollerProperties(maxConcurrency = 2, refillThreshold = 1)
        val poller = createPoller(handler, properties)
        try {
            poller.start()
            cancelling.await(5, TimeUnit.SECONDS) shouldBe true
            poller.isRunning shouldBe true
            control.failure shouldBe cause
        } finally {
            finish.complete(Unit)
            poller.destroy()
        }
    }

    @Test
    fun `destroy cancels a suspended claim without reporting a failure`() {
        val started = CountDownLatch(1)
        val stopped = CountDownLatch(1)
        val handler =
            object : PollingHandler<Int> {
                override suspend fun claim(limit: Int): List<Int> {
                    started.countDown()
                    awaitCancellation()
                }

                override suspend fun process(item: Int) = Unit
            }
        val poller = createPoller(handler)
        try {
            poller.start()
            started.await(5, TimeUnit.SECONDS) shouldBe true
            poller.stop { stopped.countDown() }
        } finally {
            poller.destroy()
        }

        stopped.await(5, TimeUnit.SECONDS) shouldBe true
        poller.isRunning shouldBe false
        control.failure shouldBe null
    }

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
        val poller = createPoller(handler, properties)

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
            control.failure shouldBe null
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
        val poller = createPoller(handler)

        try {
            poller.start()
            claims.poll(5, TimeUnit.SECONDS) shouldBe Unit
            poller.stop()
            poller.isRunning shouldBe false
            control.failure shouldBe cause

            poller.start()
            claims.poll(5, TimeUnit.SECONDS) shouldBe Unit
            control.failure shouldBe null
        } finally {
            poller.destroy()
        }
    }
}
