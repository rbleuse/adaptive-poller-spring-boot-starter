package io.github.rbleuse.poller

import io.github.rbleuse.poller.configuration.AdaptivePollerProperties
import io.github.rbleuse.poller.handler.PollingHandler
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.matchers.shouldBe
import io.mockk.coEvery
import io.mockk.coVerify
import io.mockk.mockk
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.springframework.util.backoff.BackOff
import org.springframework.util.backoff.FixedBackOff
import java.time.Duration
import kotlin.coroutines.Continuation
import kotlin.coroutines.resume
import kotlin.coroutines.suspendCoroutine
import kotlin.time.Duration.Companion.milliseconds

class PollerTest {
    private fun handler(
        claim: suspend (Int) -> List<Int>,
        process: suspend (Int) -> Unit = {},
    ) = object : PollingHandler<Int> {
        override suspend fun claim(limit: Int) = claim(limit)

        override suspend fun process(item: Int) = process(item)
    }

    private val defaults = AdaptivePollerProperties()

    private fun createPoller(
        handler: PollingHandler<Int>,
        properties: AdaptivePollerProperties,
    ) = Poller(handler, properties, properties.createIdleBackoff(), properties.createErrorBackoff())

    @Test
    fun `empty claims back off to the cap and partial work resets the sequence`() =
        runTest {
            val start = testScheduler.timeSource.markNow()
            val times = mutableListOf<Long>()
            val poller =
                createPoller(
                    handler({
                        times.add(start.elapsedNow().inWholeMilliseconds)
                        if (times.size == 7) listOf(1) else emptyList()
                    }),
                    defaults,
                )
            val job = launch { poller.run() }
            testScheduler.advanceTimeBy(39_001.milliseconds)
            poller.stop()
            job.join()
            times.zipWithNext { a, b -> b - a } shouldBe
                listOf(1000L, 2000L, 4000L, 8000L, 10000L, 10000L, 1000L, 1000L, 2000L)
        }

    @Test
    fun `notifications interrupt both kinds of idle delay and reset idle backoff`() =
        runTest {
            val start = testScheduler.timeSource.markNow()
            val times = mutableListOf<Long>()
            val poller =
                createPoller(
                    handler({
                        times.add(start.elapsedNow().inWholeMilliseconds)
                        if (times.size == 4) listOf(1) else emptyList()
                    }),
                    defaults,
                )
            val job = launch { poller.run() }
            testScheduler.advanceTimeBy(1010.milliseconds)
            poller.trigger()
            testScheduler.advanceTimeBy(1001.milliseconds)
            poller.trigger()
            testScheduler.runCurrent()
            poller.stop()
            job.join()
            times shouldBe listOf(0L, 1000L, 1010L, 2010L, 2011L)
        }

    @Test
    fun `the grouping window starts after the claim and late signals wake immediately`() =
        runTest {
            val start = testScheduler.timeSource.markNow()
            val times = mutableListOf<Long>()
            val work =
                handler({
                    times.add(start.elapsedNow().inWholeMilliseconds)
                    if (times.size == 1) delay(50.milliseconds)
                    emptyList()
                })
            val poller = createPoller(work, defaults.copy(minWakeInterval = Duration.ofMillis(25)))
            val job = launch { poller.run() }
            testScheduler.advanceTimeBy(10.milliseconds)
            poller.trigger()
            testScheduler.advanceTimeBy(64.milliseconds)
            poller.trigger()
            testScheduler.advanceTimeBy(901.milliseconds)
            poller.trigger()
            testScheduler.runCurrent()
            poller.stop()
            job.join()
            times shouldBe listOf(0L, 75L, 975L)
        }

    @Test
    fun `continuous signals do not postpone partial claims or add a second poll per window`() =
        runTest {
            val start = testScheduler.timeSource.markNow()
            val times = mutableListOf<Long>()
            val work =
                handler({
                    times.add(start.elapsedNow().inWholeMilliseconds)
                    listOf(1)
                })
            val poller = createPoller(work, defaults.copy(minWakeInterval = Duration.ofMillis(25)))
            val job = launch { poller.run() }
            repeat(19) {
                testScheduler.advanceTimeBy(5.milliseconds)
                poller.trigger()
            }
            testScheduler.advanceTimeBy(100.milliseconds)
            poller.stop()
            job.join()
            times shouldBe listOf(0L, 25L, 50L, 75L, 100L)
        }

    @Test
    fun `a shorter poll deadline wins and stop interrupts the next grouping window`() =
        runTest {
            val start = testScheduler.timeSource.markNow()
            var claims = 0
            val settings = defaults.copy(minWakeInterval = Duration.ofMillis(25), pollInterval = Duration.ofMillis(10))
            val poller = createPoller(handler({ listOf(++claims) }), settings)
            val job = launch { poller.run() }
            testScheduler.advanceTimeBy(11.milliseconds)
            poller.trigger()
            poller.stop()
            job.join()
            claims shouldBe 2
            start.elapsedNow().inWholeMilliseconds shouldBe 11L
        }

    @Test
    fun `a burst during a suspended claim results in exactly one follow-up`() =
        runTest {
            val pending = CompletableDeferred<Unit>()
            var calls = 0
            val poller =
                createPoller(
                    handler({
                        calls++
                        pending.await()
                        emptyList()
                    }),
                    defaults,
                )
            val job = launch { poller.run() }
            testScheduler.runCurrent()
            coroutineScope {
                repeat(50) { launch(Dispatchers.Default) { repeat(100) { poller.trigger() } } }
            }
            pending.complete(Unit)
            testScheduler.runCurrent()
            calls shouldBe 2
            poller.stop()
            job.join()
        }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `notifications at capacity or during refill cannot shorten the refill wait`(signalAtCapacity: Boolean) =
        runTest {
            val start = testScheduler.timeSource.markNow()
            val limits = mutableListOf<Pair<Long, Int>>()
            val poller =
                createPoller(
                    handler({
                        limits.add(start.elapsedNow().inWholeMilliseconds to it)
                        if (limits.size == 1) listOf(1, 2) else emptyList()
                    }) { delay((it * 200L).milliseconds) },
                    AdaptivePollerProperties(maxConcurrency = 2),
                )
            val job = launch { poller.run() }
            testScheduler.advanceTimeBy(10.milliseconds)
            if (signalAtCapacity) poller.trigger()
            testScheduler.advanceTimeBy(191.milliseconds)
            repeat(10) {
                poller.trigger()
                testScheduler.advanceTimeBy(10.milliseconds)
            }
            poller.stop()
            job.join()
            limits shouldBe listOf(0L to 2, 300L to 1)
            start.elapsedNow().inWholeMilliseconds shouldBe 400L
        }

    @Test
    fun `normal refill batches up to the threshold or the maximum wait`() =
        runTest {
            for (second in listOf(30L, 200L)) {
                val start = testScheduler.timeSource.markNow()
                val limits = mutableListOf<Pair<Long, Int>>()
                val work =
                    handler({
                        limits.add(start.elapsedNow().inWholeMilliseconds to it)
                        if (limits.size == 1) listOf(1, 2, 3) else emptyList()
                    }) { item ->
                        when (item) {
                            1 -> delay(10.milliseconds)
                            2 -> delay(second.milliseconds)
                            else -> delay(300.milliseconds)
                        }
                    }
                val poller = createPoller(work, AdaptivePollerProperties(maxConcurrency = 3, refillThreshold = 2))
                val job = launch { poller.run() }
                testScheduler.advanceTimeBy(120.milliseconds)
                poller.stop()
                job.join()
                val refill = if (second == 30L) 30L to 2 else 110L to 1
                limits shouldBe listOf(0L to 3, refill)
            }
        }

    @Test
    fun `a failed refill leaves workers active and retries with current capacity`() =
        runTest {
            val start = testScheduler.timeSource.markNow()
            val requests = mutableListOf<Pair<Long, Int>>()
            val poller =
                createPoller(
                    handler({
                        requests.add(start.elapsedNow().inWholeMilliseconds to it)
                        when (requests.size) {
                            1 -> listOf(1, 2, 3)
                            2 -> throw AssertionError("temporary")
                            else -> emptyList()
                        }
                    }) { delay((it * 1000L).milliseconds) },
                    AdaptivePollerProperties(maxConcurrency = 3, refillThreshold = 1),
                )
            val job = launch { poller.run() }
            testScheduler.advanceTimeBy(1500.milliseconds)
            poller.trigger()
            testScheduler.advanceTimeBy(501.milliseconds)
            poller.stop()
            job.join()
            requests shouldBe listOf(0L to 3, 1000L to 1, 2000L to 2)
            start.elapsedNow().inWholeMilliseconds shouldBe 3000L
        }

    @Test
    fun `error and idle sequences are independent and a successful claim resets errors`() =
        runTest {
            val start = testScheduler.timeSource.markNow()
            val times = mutableListOf<Long>()
            val poller =
                createPoller(
                    handler({
                        times.add(start.elapsedNow().inWholeMilliseconds)
                        when (times.size) {
                            2 -> currentCoroutineContext().cancel()
                            3 -> throw CancellationException("operation cancelled")
                            5 -> error("temporary")
                        }
                        emptyList()
                    }),
                    defaults,
                )
            val job = launch { poller.run() }
            testScheduler.advanceTimeBy(7001.milliseconds)
            poller.stop()
            job.join()
            times shouldBe listOf(0L, 1000L, 2000L, 4000L, 6000L, 7000L)
        }

    @Test
    fun `notifications cannot shorten successive error waits`() =
        runTest {
            val start = testScheduler.timeSource.markNow()
            val times = mutableListOf<Long>()
            val poller =
                createPoller(
                    handler({
                        times.add(start.elapsedNow().inWholeMilliseconds)
                        error("failure")
                    }),
                    defaults,
                )
            val job = launch { poller.run() }
            repeat(32) {
                testScheduler.advanceTimeBy(100.milliseconds)
                poller.trigger()
            }
            poller.stop()
            job.join()
            times shouldBe listOf(0L, 1000L, 3000L)
            start.elapsedNow().inWholeMilliseconds shouldBe 3200L
        }

    @Test
    fun `broken or exhausted custom backoffs cannot terminate the loop`() =
        runTest {
            val start = testScheduler.timeSource.markNow()
            val times = mutableListOf<Long>()
            val poller =
                Poller(
                    handler({
                        times.add(start.elapsedNow().inWholeMilliseconds)
                        if (times.size == 1) error("claim failed")
                        emptyList()
                    }),
                    defaults,
                    FixedBackOff(5, 1),
                ) { error("broken policy") }
            val job = launch { poller.run() }
            testScheduler.advanceTimeBy(2011.milliseconds)
            poller.stop()
            job.join()
            times shouldBe listOf(0L, 1000L, 1005L, 2005L, 2010L)
        }

    @Test
    fun `stop during a claim drains even excess items with bounded concurrency`() =
        runTest {
            val claimed = CompletableDeferred<List<Int>>()
            val finished = mutableListOf<Int>()
            var peak = 0
            var active = 0
            var calls = 0
            val poller =
                createPoller(
                    handler({
                        calls++
                        claimed.await()
                    }) {
                        peak = maxOf(peak, ++active)
                        delay(10.milliseconds)
                        active--
                        finished.add(it)
                    },
                    AdaptivePollerProperties(maxConcurrency = 2),
                )
            val job = launch { poller.run() }
            testScheduler.runCurrent()
            poller.stop()
            poller.trigger()
            claimed.complete((1..7).toList())
            job.join()
            calls shouldBe 1
            peak shouldBe 2
            finished.sorted() shouldBe (1..7).toList()
            poller.inFlight shouldBe 0
        }

    @Test
    fun `failed batch iteration preserves submitted workers and refills only free slots`() =
        runTest {
            val start = testScheduler.timeSource.markNow()
            val requests = mutableListOf<Pair<Long, Int>>()
            val processed = mutableListOf<Int>()
            val broken =
                object : AbstractList<Int>() {
                    override val size = 2

                    override fun get(index: Int) = if (index == 0) 1 else error("batch iteration failed")
                }
            val work =
                handler({
                    requests.add(start.elapsedNow().inWholeMilliseconds to it)
                    if (requests.size == 1) broken else listOf(2)
                }) { item ->
                    if (item == 1) delay(1500.milliseconds)
                    processed.add(item)
                }
            val poller = createPoller(work, AdaptivePollerProperties(maxConcurrency = 3, refillThreshold = 1))
            val job = launch { poller.run() }
            testScheduler.advanceTimeBy(1001.milliseconds)
            poller.stop()
            job.join()
            requests shouldBe listOf(0L to 3, 1000L to 2)
            processed shouldBe listOf(2, 1)
            poller.inFlight shouldBe 0
        }

    @Test
    fun `forced cancellation stops batch submission while slots are still free`() =
        runTest {
            val visited = mutableListOf<Int>()
            val processed = mutableListOf<Int>()
            lateinit var job: Job
            val batch =
                object : AbstractList<Int>() {
                    override val size = 4

                    override fun get(index: Int): Int {
                        visited.add(index)
                        if (index == 1) job.cancel()
                        return index
                    }
                }
            val poller = createPoller(handler({ batch }) { processed.add(it) }, defaults)
            job = launch { poller.run() }
            job.join()

            job.isCancelled shouldBe true
            visited shouldBe listOf(0, 1)
            processed.isEmpty() shouldBe true
            poller.inFlight shouldBe 0
        }

    @Test
    @OptIn(ExperimentalCoroutinesApi::class)
    fun `a worker cancelled before starting releases its slot for the next claim`() =
        runTest {
            val limits = mutableListOf<Int>()
            val started = mutableListOf<Int>()
            val release = CompletableDeferred<Unit>()
            val work =
                handler({
                    limits.add(it)
                    if (limits.size == 1) listOf(1, 2, 3) else emptyList()
                }) { item ->
                    started.add(item)
                    if (item == 1) {
                        // The process call has its own scope inside the worker.
                        val worker = currentCoroutineContext().job.parent!!
                        val siblings = worker.parent!!.children
                        siblings.first { it !== worker }.cancel()
                    }
                    release.await()
                }
            val poller = createPoller(work, AdaptivePollerProperties(maxConcurrency = 3))
            val job = launch { poller.run() }
            testScheduler.advanceTimeBy(101.milliseconds)
            started.size shouldBe 2
            limits shouldBe listOf(3, 1)
            poller.inFlight shouldBe 2
            poller.stop()
            release.complete(Unit)
            job.join()
            poller.inFlight shouldBe 0
        }

    @Test
    fun `a full batch skips the grouping window and stop drains at capacity`() =
        runTest {
            val release = CompletableDeferred<Unit>()
            val processed = mutableListOf<Int>()
            var claims = 0
            val work =
                handler({ listOf(++claims) }) { item ->
                    if (item == 2) release.await()
                    processed.add(item)
                }
            val settings = AdaptivePollerProperties(maxConcurrency = 1, minWakeInterval = Duration.ofMillis(25))
            val poller = createPoller(work, settings)
            val job = launch { poller.run() }
            testScheduler.runCurrent()
            claims shouldBe 2
            poller.trigger()
            poller.stop()
            testScheduler.runCurrent()
            job.isCompleted shouldBe false
            release.complete(Unit)
            job.join()
            claims shouldBe 2
            processed shouldBe listOf(1, 2)
            poller.inFlight shouldBe 0
        }

    @Test
    fun `stop interrupts error backoff and still drains workers`() =
        runTest {
            val start = testScheduler.timeSource.markNow()
            var claims = 0
            val work =
                handler({
                    if (++claims == 1) listOf(1) else error("claim failed")
                }) { delay(1500.milliseconds) }
            val poller = createPoller(work, defaults)
            val job = launch { poller.run() }
            testScheduler.advanceTimeBy(1200.milliseconds)
            poller.trigger()
            poller.stop()
            job.join()
            claims shouldBe 2
            start.elapsedNow().inWholeMilliseconds shouldBe 1500L
            poller.inFlight shouldBe 0
        }

    @Test
    fun `callback failures do not cause reprocessing or affect siblings`() =
        runTest {
            val handler = mockk<PollingHandler<Int>>(relaxUnitFun = true)
            val cause = IllegalStateException("failed")
            coEvery { handler.claim(any()) } returns listOf(1, 2, 3)
            coEvery { handler.process(1) } throws cause
            coEvery { handler.onProcessFailure(1, any()) } throws IllegalStateException("failure callback")
            coEvery { handler.onProcessSuccess(2) } throws IllegalStateException("success callback")
            val poller = createPoller(handler, defaults)
            val job = launch { poller.run() }
            testScheduler.runCurrent()
            poller.stop()
            job.join()
            coVerify(exactly = 1) {
                // Coroutine stack trace recovery can copy the exception and keep the original as its cause.
                handler.onProcessFailure(1, match { it === cause || it.cause === cause })
                handler.onProcessSuccess(2)
                handler.onProcessSuccess(3)
            }
            coVerify(exactly = 0) {
                handler.onProcessSuccess(1)
                handler.onProcessFailure(2, any())
            }
            coVerify(exactly = 3) { handler.process(any()) }
            poller.inFlight shouldBe 0
        }

    @ParameterizedTest
    @ValueSource(strings = ["process", "success", "failure"])
    fun `a recoverable child failure stays local and the next claim succeeds`(stage: String) =
        runTest {
            val error = IllegalStateException(stage)
            val successes = mutableListOf<Int>()
            val failures = mutableListOf<Pair<Int, Throwable>>()
            var claims = 0
            lateinit var poller: Poller<Int>

            suspend fun failInChild() {
                // Return before the child runs, so an early success callback would be observable.
                CoroutineScope(currentCoroutineContext()).launch { throw error }
            }

            val work =
                object : PollingHandler<Int> {
                    override suspend fun claim(limit: Int): List<Int> {
                        if (++claims == 2) poller.stop()
                        return listOf(claims)
                    }

                    override suspend fun process(item: Int) {
                        if (item == 1 && stage == "process") failInChild()
                        if (item == 1 && stage == "failure") throw error
                    }

                    override suspend fun onProcessSuccess(item: Int) {
                        successes.add(item)
                        if (item == 1 && stage == "success") failInChild()
                    }

                    override suspend fun onProcessFailure(
                        item: Int,
                        cause: Throwable,
                    ) {
                        failures.add(item to cause)
                        if (stage == "failure") failInChild()
                    }
                }
            poller = createPoller(work, AdaptivePollerProperties(maxConcurrency = 1))
            poller.run()

            successes shouldBe if (stage == "success") listOf(1, 2) else listOf(2)
            failures shouldBe if (stage == "success") emptyList() else listOf(1 to error)
            claims shouldBe 2
            poller.failure shouldBe null
            poller.inFlight shouldBe 0
        }

    @Test
    fun `parent cancellation releases all slots without failure callbacks`() =
        runTest {
            val handler = mockk<PollingHandler<Int>>()
            coEvery { handler.claim(2) } returns listOf(1, 2)
            coEvery { handler.process(any()) } coAnswers { awaitCancellation() }
            val poller = createPoller(handler, AdaptivePollerProperties(maxConcurrency = 2))
            val job = launch { poller.run() }
            testScheduler.runCurrent()
            poller.inFlight shouldBe 2
            job.cancelAndJoin()
            poller.inFlight shouldBe 0
            coVerify(exactly = 0) { handler.onProcessFailure(any(), any()) }
        }

    @Test
    fun `processing that returns after cancellation does not start a callback`() =
        runTest {
            val handler = mockk<PollingHandler<Int>>(relaxUnitFun = true)
            var processing: Continuation<Unit>? = null
            var processingReturned = false
            coEvery { handler.claim(1) } returns listOf(1)
            coEvery { handler.process(1) } coAnswers {
                // Simulate a handler that keeps running after its coroutine is cancelled.
                suspendCoroutine { processing = it }
                processingReturned = true
            }
            val poller = createPoller(handler, AdaptivePollerProperties(maxConcurrency = 1))
            val job = launch { poller.run() }
            testScheduler.runCurrent()

            job.cancel()
            checkNotNull(processing).resume(Unit)
            job.join()

            processingReturned shouldBe true
            coVerify(exactly = 0) {
                handler.onProcessSuccess(1)
                handler.onProcessFailure(1, any())
            }
            poller.inFlight shouldBe 0
        }

    @Test
    fun `stop wakes the refill wait and drains active workers without another claim`() =
        runTest {
            val start = testScheduler.timeSource.markNow()
            var calls = 0
            val poller =
                createPoller(
                    handler({
                        calls++
                        listOf(1, 2)
                    }) { if (it == 2) delay(200.milliseconds) },
                    AdaptivePollerProperties(maxConcurrency = 2),
                )
            val job = launch { poller.run() }
            testScheduler.advanceTimeBy(50.milliseconds)
            poller.stop()
            poller.trigger()
            job.join()
            calls shouldBe 1
            start.elapsedNow().inWholeMilliseconds shouldBe 200L
        }

    @Test
    fun `forced cancellation interrupts error delay without retry`() =
        runTest {
            val start = testScheduler.timeSource.markNow()
            var calls = 0
            val poller =
                createPoller(
                    handler({
                        calls++
                        error("unavailable")
                    }),
                    defaults,
                )
            val job = launch { poller.run() }
            testScheduler.advanceTimeBy(50.milliseconds)
            job.cancelAndJoin()
            calls shouldBe 1
            start.elapsedNow().inWholeMilliseconds shouldBe 50L
        }

    @Test
    fun `VM errors escape the claim loop`() =
        runTest {
            val poller = createPoller(handler({ throw InternalError() }), defaults)
            shouldThrow<InternalError> { poller.run() }
        }

    @ParameterizedTest
    @ValueSource(strings = ["claim", "idle", "error", "process", "success", "failure"])
    fun `linkage errors terminate polling without retrying`(stage: String) =
        runTest {
            val fatal = NoSuchMethodError(stage)
            var claims = 0
            val handler =
                object : PollingHandler<Int> {
                    override suspend fun claim(limit: Int): List<Int> {
                        if (++claims > 1) throw InternalError("unexpected retry")
                        return when (stage) {
                            "claim" -> throw fatal
                            "idle" -> emptyList()
                            "error" -> error("claim failed")
                            else -> listOf(1)
                        }
                    }

                    override suspend fun process(item: Int) {
                        if (stage == "process") throw fatal
                        if (stage == "failure") error("processing failed")
                    }

                    override suspend fun onProcessSuccess(item: Int) {
                        if (stage == "success") throw fatal
                    }

                    override suspend fun onProcessFailure(
                        item: Int,
                        cause: Throwable,
                    ) {
                        if (stage == "failure") throw fatal
                    }
                }
            val broken = BackOff { throw fatal }
            val properties = AdaptivePollerProperties(maxConcurrency = 1)
            val poller =
                Poller(
                    handler,
                    properties,
                    if (stage == "idle") broken else properties.createIdleBackoff(),
                    if (stage == "error") broken else properties.createErrorBackoff(),
                )
            shouldThrow<NoSuchMethodError> { poller.run() } shouldBe fatal
            claims shouldBe 1
            poller.failure shouldBe fatal
            poller.inFlight shouldBe 0
        }

    @Test
    fun `a fatal error from a worker child is reported`() =
        runTest {
            val cause = NoSuchMethodError("worker child failed")
            val work =
                handler({ listOf(1) }) {
                    CoroutineScope(currentCoroutineContext()).launch { throw cause }.join()
                }
            val poller = createPoller(work, AdaptivePollerProperties(maxConcurrency = 1))

            shouldThrow<NoSuchMethodError> { poller.run() } shouldBe cause
            poller.failure shouldBe cause
        }

    @Test
    fun `a worker VM error cancels siblings and prevents another claim`() =
        runTest {
            var calls = 0
            val cause = InternalError("worker failed")
            val work =
                handler({
                    if (++calls > 1) throw InternalError("unexpected retry")
                    listOf(1, 2)
                }) {
                    if (it == 1) awaitCancellation()
                    throw cause
                }
            val poller = createPoller(work, AdaptivePollerProperties(maxConcurrency = 2, refillThreshold = 1))
            shouldThrow<InternalError> { poller.run() } shouldBe cause
            calls shouldBe 1
            poller.inFlight shouldBe 0
        }

    @Test
    fun `linear and fixed policies provide fresh Spring executions`() {
        val options =
            AdaptivePollerProperties.Backoff(
                type = AdaptivePollerProperties.Strategy.LINEAR,
                maxInterval = Duration.ofMillis(2500),
            )
        val linear = options.create()
        val first = linear.start()
        List(4) { first.nextBackOff() } shouldBe listOf(1000L, 2000L, 2500L, 2500L)
        linear.start().nextBackOff() shouldBe 1000L
        val fixed = options.copy(type = AdaptivePollerProperties.Strategy.FIXED).create().start()
        List(3) { fixed.nextBackOff() } shouldBe listOf(1000L, 1000L, 1000L)
    }

    @Test
    fun `exponential backoff retains fractional growth up to the cap`() {
        val options =
            AdaptivePollerProperties.Backoff(
                initialInterval = Duration.ofMillis(1),
                maxInterval = Duration.ofMillis(10),
                multiplier = 1.5,
            )
        val backoff = options.create()
        val first = backoff.start()
        List(8) { first.nextBackOff() } shouldBe listOf(1L, 1L, 2L, 3L, 5L, 7L, 10L, 10L)
        backoff.start().nextBackOff() shouldBe 1L

        val constant = options.copy(multiplier = 1.0).create().start()
        List(3) { constant.nextBackOff() } shouldBe listOf(1L, 1L, 1L)
    }

    @Test
    fun `invalid limits and delays fail fast`() {
        shouldThrow<IllegalArgumentException> { AdaptivePollerProperties(maxConcurrency = 0) }
        shouldThrow<IllegalArgumentException> { AdaptivePollerProperties(maxConcurrency = 2, refillThreshold = 3) }
        shouldThrow<IllegalArgumentException> { defaults.copy(pollInterval = Duration.ZERO) }
        shouldThrow<IllegalArgumentException> { defaults.copy(minWakeInterval = Duration.ofNanos(-1)) }
        shouldThrow<IllegalArgumentException> { defaults.copy(minWakeInterval = Duration.ofSeconds(Long.MAX_VALUE)) }
        shouldThrow<IllegalArgumentException> { defaults.idleBackoff.copy(multiplier = 0.5).create() }
        shouldThrow<IllegalArgumentException> { defaults.errorBackoff.copy(initialInterval = Duration.ZERO).create() }
    }

    @Test
    fun `optional waits accept zero or at least one millisecond`() {
        val subMillisecond = Duration.ofNanos(999_999)
        val oneMillisecond = Duration.ofMillis(1)
        defaults.copy(refillMaxWait = Duration.ZERO).refillMaxWaitMillis shouldBe 0L
        defaults.copy(minWakeInterval = Duration.ZERO).minWakeIntervalMillis shouldBe 0L
        defaults.copy(refillMaxWait = oneMillisecond).refillMaxWaitMillis shouldBe 1L
        defaults.copy(minWakeInterval = oneMillisecond).minWakeIntervalMillis shouldBe 1L
        shouldThrow<IllegalArgumentException> { defaults.copy(refillMaxWait = subMillisecond) }
        shouldThrow<IllegalArgumentException> { defaults.copy(minWakeInterval = subMillisecond) }
    }

    @Test
    fun `durations used by the poller must fit in milliseconds`() {
        val limit = Duration.ofMillis(Long.MAX_VALUE)
        val overflow = limit.plusMillis(1)
        val backoff = defaults.idleBackoff
        val linear = backoff.copy(type = AdaptivePollerProperties.Strategy.LINEAR)
        defaults.copy(refillMaxWait = limit).refillMaxWaitMillis shouldBe Long.MAX_VALUE
        defaults.copy(pollInterval = limit).pollIntervalMillis shouldBe Long.MAX_VALUE
        val invalid =
            mapOf<String, () -> Any>(
                "refill-max-wait" to { defaults.copy(refillMaxWait = overflow) },
                "min-wake-interval" to { defaults.copy(minWakeInterval = overflow) },
                "poll-interval" to { defaults.copy(pollInterval = overflow) },
                "backoff.initial-interval" to { backoff.copy(initialInterval = overflow).create() },
                "backoff.max-interval" to { backoff.copy(maxInterval = overflow).create() },
                "backoff.increment" to { linear.copy(increment = overflow).create() },
            )
        invalid.forEach { (name, create) ->
            shouldThrow<IllegalArgumentException> { create() }.message shouldBe "$name must fit in milliseconds"
        }
    }

    @Test
    fun `fixed backoff ignores unused durations`() {
        val backoff =
            defaults.idleBackoff.copy(
                type = AdaptivePollerProperties.Strategy.FIXED,
                maxInterval = Duration.ofSeconds(Long.MAX_VALUE),
                increment = Duration.ofSeconds(Long.MAX_VALUE),
            )
        backoff.create().start().nextBackOff() shouldBe 1000L
    }
}
