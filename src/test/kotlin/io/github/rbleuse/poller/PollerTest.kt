package io.github.rbleuse.poller

import io.github.rbleuse.poller.configuration.AdaptivePollerProperties
import io.github.rbleuse.poller.handler.PollingHandler
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.TestCoroutineScheduler
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.springframework.util.backoff.BackOff
import org.springframework.util.backoff.FixedBackOff
import java.time.Duration
import java.util.concurrent.CancellationException
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executor
import java.util.concurrent.Executors
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.TimeUnit
import kotlin.time.Duration.Companion.milliseconds

internal fun Job.awaitCompletion() = runBlocking { withTimeout(5000L.milliseconds) { join() } }

@OptIn(ExperimentalCoroutinesApi::class)
class PollerTest {
    private fun handler(
        claim: (Int) -> List<Int>,
        onSuccess: (Int) -> Unit = {},
        onFailure: (Int, Throwable) -> Unit = { _, _ -> },
        process: (Int) -> Unit = {},
    ) = object : PollingHandler<Int> {
        override fun claim(limit: Int) = claim(limit)

        override fun process(item: Int) = process(item)

        override fun onProcessSuccess(item: Int) = onSuccess(item)

        override fun onProcessFailure(
            item: Int,
            cause: Throwable,
        ) = onFailure(item, cause)
    }

    private val defaults = AdaptivePollerProperties()
    private val single = AdaptivePollerProperties(maxConcurrency = 1)
    private val workers = Executors.newFixedThreadPool(4)
    private val coordinator = Executors.newSingleThreadExecutor()
    private lateinit var poller: Poller<Int>
    private lateinit var job: Job

    @AfterEach
    fun close() {
        if (::job.isInitialized) job.cancel()
        workers.shutdownNow()
        coordinator.shutdownNow()
    }

    private fun createPoller(
        work: PollingHandler<Int>,
        properties: AdaptivePollerProperties = defaults,
        executor: Executor = workers,
        idle: BackOff = properties.createIdleBackoff(),
        errors: BackOff = properties.createErrorBackoff(),
    ) {
        poller = Poller(work, properties, idle, errors, executor)
    }

    private fun finish(failure: Throwable? = null) {
        job.awaitCompletion()
        poller.failure shouldBe failure
        poller.inFlight shouldBe 0
    }

    private lateinit var time: TestCoroutineScheduler
    private val requests = mutableListOf<Pair<Long, Int>>()
    private val times get() = requests.map { it.first }

    private fun simulate(
        until: Long,
        settings: AdaptivePollerProperties = defaults,
        releases: List<Long> = emptyList(),
        signals: List<Long> = emptyList(),
        idle: BackOff = settings.createIdleBackoff(),
        errors: BackOff = settings.createErrorBackoff(),
        claim: (Int) -> List<Int>,
    ) = runTest {
        time = testScheduler
        val schedule = releases.iterator()
        val executor =
            Executor { task ->
                if (schedule.hasNext()) {
                    val at = schedule.next()
                    launch {
                        delay((at - time.currentTime).milliseconds)
                        task.run()
                    }
                } else {
                    task.run()
                }
            }
        val work =
            handler({ limit ->
                requests.add(time.currentTime to limit)
                check(requests.size < 100) { "unexpected hot loop" }
                claim(requests.size)
            })
        createPoller(work, settings, executor, idle, errors)
        signals.forEach {
            launch {
                delay(it.milliseconds)
                poller.trigger()
            }
        }
        val loop = launch { poller.run() }
        time.advanceTimeBy(until)
        poller.stop()
        loop.join()
        poller.failure shouldBe null
        poller.inFlight shouldBe 0
        requests.all { it.second in 1..settings.maxConcurrency } shouldBe true
    }

    @Test
    fun `empty claims back off to the cap and partial work resets the sequence`() {
        simulate(39001) { if (it == 7) listOf(1) else emptyList() }
        times.zipWithNext { a, b -> b - a } shouldBe listOf(1000L, 2000L, 4000L, 8000L, 10000L, 10000L, 1000L, 1000L, 2000L)
    }

    @Test
    fun `notifications interrupt both kinds of idle delay and reset idle backoff`() {
        simulate(2012, signals = listOf(1010, 2011)) { if (it == 4) listOf(1) else emptyList() }
        times shouldBe listOf(0L, 1000L, 1010L, 2010L, 2011L)
    }

    private val grouped = defaults.copy(minWakeInterval = Duration.ofMillis(25))

    @Test
    fun `the grouping window starts after the claim and late signals wake immediately`() {
        simulate(976, grouped, signals = listOf(74, 975)) {
            if (it == 1) {
                time.advanceTimeBy(10)
                poller.trigger()
                time.advanceTimeBy(40)
            }
            emptyList()
        }
        times shouldBe listOf(0L, 75L, 975L)
    }

    @Test
    fun `continuous signals do not postpone partial claims or add a second poll per window`() {
        simulate(195, grouped, signals = (5L..95L step 5).toList()) { listOf(1) }
        times shouldBe listOf(0L, 25L, 50L, 75L, 100L)
    }

    @Test
    fun `a shorter poll deadline wins and stop interrupts the next grouping window`() {
        simulate(11, grouped.copy(pollInterval = Duration.ofMillis(10))) { listOf(it) }
        times shouldBe listOf(0L, 10L)
        time.currentTime shouldBe 11L
    }

    @Test
    fun `a burst during a blocked claim results in exactly one follow-up`() {
        simulate(50) {
            if (it == 1) {
                List(50) {
                    workers.submit { repeat(100) { poller.trigger() } }
                }.forEach { it.get(5, TimeUnit.SECONDS) }
            }
            emptyList()
        }
        times shouldBe listOf(0L, 0L)
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `notifications at capacity or during refill cannot shorten the refill wait`(signalAtCapacity: Boolean) {
        val signals = (201L..291L step 10).toList() + if (signalAtCapacity) listOf(10L) else emptyList()
        simulate(301, AdaptivePollerProperties(maxConcurrency = 2), listOf(200, 400), signals) {
            if (it == 1) listOf(1, 2) else emptyList()
        }
        requests shouldBe listOf(0L to 2, 300L to 1)
    }

    @ParameterizedTest
    @ValueSource(longs = [30, 200])
    fun `normal refill batches up to the threshold or the maximum wait`(second: Long) {
        simulate(120, AdaptivePollerProperties(maxConcurrency = 3, refillThreshold = 2), listOf(10, second, 300)) {
            if (it == 1) listOf(1, 2, 3) else emptyList()
        }
        val refill = if (second == 30L) 30L to 2 else 110L to 1
        requests shouldBe listOf(0L to 3, refill)
    }

    @Test
    fun `refill starts after the partial pause even with free capacity`() {
        val settings = AdaptivePollerProperties(maxConcurrency = 2, pollInterval = Duration.ofMillis(50))
        simulate(151, settings, listOf(300), listOf(60, 110)) { if (it == 1) listOf(1) else emptyList() }
        requests shouldBe listOf(0L to 2, 150L to 1)
    }

    @Test
    fun `ten free slots out of a hundred admit a new batch`() {
        simulate(20, releases = (1L..10L).toList() + List(90) { 200L }) { if (it == 1) (1..100).toList() else emptyList() }
        requests shouldBe listOf(0L to 100, 10L to 10)
    }

    @Test
    fun `zero refill admits the first free slot`() {
        simulate(50, AdaptivePollerProperties(maxConcurrency = 2, refillMaxWait = Duration.ZERO), listOf(10, 200)) {
            if (it == 1) listOf(1, 2) else emptyList()
        }
        requests shouldBe listOf(0L to 2, 10L to 1)
    }

    @Test
    fun `a failed refill leaves workers active and retries with current capacity`() {
        simulate(2001, AdaptivePollerProperties(maxConcurrency = 3, refillThreshold = 1), listOf(1000, 2000, 3000), listOf(1500)) {
            when (it) {
                1 -> listOf(1, 2, 3)
                2 -> throw AssertionError("temporary")
                else -> emptyList()
            }
        }
        requests shouldBe listOf(0L to 3, 1000L to 1, 2000L to 2)
    }

    @Test
    fun `error and idle sequences are independent and a successful claim resets errors`() {
        simulate(7001) {
            when (it) {
                2, 3 -> throw CancellationException("operation cancelled")
                5 -> error("temporary")
            }
            emptyList()
        }
        times shouldBe listOf(0L, 1000L, 2000L, 4000L, 6000L, 7000L)
    }

    @Test
    fun `notifications cannot shorten successive error waits`() {
        simulate(3200, signals = (100L..3100L step 100).toList()) { error("failure") }
        times shouldBe listOf(0L, 1000L, 3000L)
    }

    @Test
    fun `broken or exhausted custom backoffs cannot terminate the loop`() {
        simulate(2011, idle = FixedBackOff(5, 1), errors = BackOff { error("broken policy") }) {
            if (it == 1) error("claim failed")
            emptyList()
        }
        times shouldBe listOf(0L, 1000L, 1005L, 2005L, 2010L)
    }

    @Test
    fun `stop wakes the refill wait and drains active workers without another claim`() {
        simulate(50, AdaptivePollerProperties(maxConcurrency = 2), listOf(1, 200)) { listOf(1, 2) }
        times shouldBe listOf(0L)
    }

    @Test
    fun `stop interrupts error backoff and still drains workers`() {
        simulate(1200, releases = listOf(1500), signals = listOf(1100)) { if (it == 1) listOf(1) else error("failure") }
        times shouldBe listOf(0L, 1000L)
    }

    @Test
    fun `a full batch skips the grouping window and stop drains at capacity`() {
        simulate(10, single.copy(minWakeInterval = Duration.ofMillis(25)), listOf(1, 100), listOf(5)) { listOf(it) }
        times shouldBe listOf(0L, 1L)
    }

    @Test
    fun `cyclic recoverable failures do not prevent a retry`() {
        val cause = IllegalStateException("claim")
        cause.addSuppressed(IllegalArgumentException("cleanup", cause))
        simulate(1001) { if (it == 1) throw cause else emptyList() }
        times shouldBe listOf(0L, 1000L)
    }

    @ParameterizedTest
    @ValueSource(strings = ["failure", "interrupted", "cancelled"])
    fun `handler failures allow the next claim while another item is still processing`(reason: String) {
        val cause =
            when (reason) {
                "interrupted" -> InterruptedException(reason)
                "cancelled" -> CancellationException(reason)
                else -> IllegalStateException(reason)
            }
        val started = CountDownLatch(1)
        val recovered = CountDownLatch(1)
        val limits = mutableListOf<Int>()
        val successes = ConcurrentLinkedQueue<Int>()
        val failures = ConcurrentLinkedQueue<Pair<Int, Throwable>>()
        val work =
            handler(
                claim = { limit ->
                    limits.add(limit)
                    when (limits.size) {
                        1 -> {
                            listOf(1, 2)
                        }

                        2 -> {
                            throw cause
                        }

                        else -> {
                            poller.stop()
                            listOf(3)
                        }
                    }
                },
                onSuccess = { successes.add(it) },
                onFailure = { item, failure -> failures.add(item to failure) },
            ) { item ->
                when (item) {
                    1 -> {
                        started.countDown()
                        check(recovered.await(5, TimeUnit.SECONDS))
                    }

                    2 -> {
                        check(started.await(5, TimeUnit.SECONDS))
                        throw cause
                    }

                    3 -> {
                        recovered.countDown()
                    }
                }
            }
        createPoller(work, AdaptivePollerProperties(maxConcurrency = 2, refillThreshold = 1), errors = FixedBackOff(1, 1))
        job = poller.start(coordinator)
        finish()
        limits shouldBe listOf(2, 1, 1)
        failures.toList() shouldBe listOf(2 to cause)
        successes.sorted() shouldBe listOf(1, 3)
    }

    @Test
    fun `callback failures do not cause reprocessing or affect siblings`() {
        val processed = ConcurrentLinkedQueue<Int>()
        val successes = ConcurrentLinkedQueue<Int>()
        val failures = ConcurrentLinkedQueue<Pair<Int, Throwable>>()
        val cause = IllegalStateException("failed")
        val work =
            handler(
                claim = { listOf(1, 2, 3) },
                onSuccess = {
                    successes.add(it)
                    if (it == 2) error("success callback")
                },
                onFailure = { item, failure ->
                    failures.add(item to failure)
                    error("failure callback")
                },
            ) {
                processed.add(it)
                if (it == 1) throw cause
            }
        val claimed = CountDownLatch(1)
        createPoller(
            object : PollingHandler<Int> by work {
                override fun claim(limit: Int): List<Int> {
                    claimed.countDown()
                    return work.claim(limit)
                }
            },
        )
        job = poller.start(coordinator)
        claimed.await(5, TimeUnit.SECONDS) shouldBe true
        poller.stop()
        finish()

        processed.sorted() shouldBe listOf(1, 2, 3)
        successes.sorted() shouldBe listOf(2, 3)
        val (item, failure) = failures.single()
        item shouldBe 1
        failure shouldBe cause
        poller.inFlight shouldBe 0
    }

    @ParameterizedTest
    @ValueSource(strings = ["process", "success", "failure"])
    fun `a recoverable child failure stays local and the next claim succeeds`(stage: String) {
        val error = IllegalStateException(stage)
        val successes = ConcurrentLinkedQueue<Int>()
        val failures = ConcurrentLinkedQueue<Pair<Int, Throwable>>()
        var claims = 0

        fun failInChild() {
            try {
                CompletableFuture.runAsync { throw error }.join()
            } catch (failure: java.util.concurrent.CompletionException) {
                throw failure.cause!!
            }
        }
        val work =
            handler(
                claim = {
                    if (++claims == 2) poller.stop()
                    listOf(claims)
                },
                onSuccess = { item ->
                    successes.add(item)
                    if (item == 1 && stage == "success") failInChild()
                },
                onFailure = { item, cause ->
                    failures.add(item to cause)
                    if (stage == "failure") failInChild()
                },
            ) { item ->
                if (item == 1 && stage == "process") failInChild()
                if (item == 1 && stage == "failure") throw error
            }
        createPoller(work, single)
        job = poller.start(coordinator)
        finish()

        successes.toList() shouldBe if (stage == "success") listOf(1, 2) else listOf(2)
        failures.toList() shouldBe if (stage == "success") emptyList() else listOf(1 to error)
        claims shouldBe 2
        poller.failure shouldBe null
        poller.inFlight shouldBe 0
    }

    @Test
    fun `stop during a claim drains even excess items with bounded concurrency`() {
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        val both = CountDownLatch(2)
        val finished = ConcurrentLinkedQueue<Int>()
        var calls = 0
        val work =
            handler({
                calls++
                entered.countDown()
                release.await()
                (1..7).toList()
            }, onSuccess = { finished.add(it) }) {
                both.countDown()
                check(both.await(5, TimeUnit.SECONDS))
                check(poller.inFlight in 1..2)
            }
        createPoller(work, AdaptivePollerProperties(maxConcurrency = 2))
        job = poller.start(coordinator)
        entered.await(5, TimeUnit.SECONDS) shouldBe true
        poller.stop()
        poller.trigger()
        release.countDown()
        finish()
        calls shouldBe 1
        finished.sorted() shouldBe (1..7).toList()
    }

    @Test
    fun `failed batch iteration preserves submitted workers and refills only free slots`() =
        runTest {
            time = testScheduler
            val broken =
                object : AbstractList<Int>() {
                    override val size = 2

                    override fun get(index: Int) = if (index == 0) 1 else error("batch iteration failed")
                }
            val processed = mutableListOf<Int>()
            val work =
                handler({
                    requests.add(time.currentTime to it)
                    if (requests.size == 1) broken else listOf(2)
                }) { processed.add(it) }
            val schedule = listOf(1500L, 1000L).iterator()
            createPoller(
                work,
                AdaptivePollerProperties(maxConcurrency = 3, refillThreshold = 1),
                { task ->
                    val at = schedule.next()
                    launch {
                        delay((at - time.currentTime).milliseconds)
                        task.run()
                    }
                },
            )
            val loop = launch { poller.run() }
            time.advanceTimeBy(1001)
            poller.stop()
            loop.join()
            requests shouldBe listOf(0L to 3, 1000L to 2)
            processed shouldBe listOf(2, 1)
        }

    @Test
    fun `a queued worker skips the handler and releases its slot when delivered after cancellation`() {
        val processed = mutableListOf<Int>()
        val queued = java.util.concurrent.LinkedBlockingQueue<Runnable>()
        createPoller(handler({ listOf(1, 2) }) { processed.add(it) }, single, { queued.add(it) })
        job = poller.start(coordinator)
        val task = queued.poll(5, TimeUnit.SECONDS)!!
        poller.stop()
        job.cancel()
        poller.inFlight shouldBe 1
        job.isCompleted shouldBe false
        task.run()
        finish()
        queued.isEmpty() shouldBe true
        processed.isEmpty() shouldBe true
    }

    @Test
    fun `a rejected worker releases its slot and the next item can run`() {
        var attempts = 0
        val processed = mutableListOf<Int>()
        val executor =
            Executor { task ->
                if (++attempts == 1) throw RejectedExecutionException()
                task.run()
            }
        createPoller(
            handler({
                if (attempts == 1) poller.stop()
                listOf(attempts + 1)
            }) { processed.add(it) },
            single,
            executor,
            errors = { throw InternalError("worker rejection must not enter claim backoff") },
        )
        job = poller.start(coordinator)
        finish()
        processed shouldBe listOf(2)
    }

    @Test
    fun `forced cancellation interrupts error delay without retry`() {
        var calls = 0
        val waiting = CountDownLatch(1)
        createPoller(
            handler({
                calls++
                error("unavailable")
            }),
            errors =
                BackOff {
                    waiting.countDown()
                    org.springframework.util.backoff
                        .BackOffExecution { 60000L }
                },
        )
        job = poller.start(coordinator)
        waiting.await(5, TimeUnit.SECONDS) shouldBe true
        poller.stop()
        job.cancel()
        finish()
        calls shouldBe 1
    }

    @Test
    fun `cancellation releases every slot without callbacks even when a worker returns late`() {
        val callbacks = ConcurrentLinkedQueue<Int>()
        val started = CountDownLatch(2)
        val interrupted = CountDownLatch(2)
        val release = CountDownLatch(1)
        val returned = CountDownLatch(1)
        val work =
            handler({ listOf(1, 2) }, { callbacks.add(it) }, { item, _ -> callbacks.add(item) }) {
                started.countDown()
                try {
                    CountDownLatch(1).await()
                } catch (failure: InterruptedException) {
                    interrupted.countDown()
                    if (it == 1) throw failure
                    release.await()
                    returned.countDown()
                }
            }
        createPoller(work, AdaptivePollerProperties(maxConcurrency = 2))
        job = poller.start(coordinator)
        started.await(5, TimeUnit.SECONDS) shouldBe true
        poller.inFlight shouldBe 2
        poller.stop()
        job.cancel()
        interrupted.await(5, TimeUnit.SECONDS) shouldBe true
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
        while (poller.inFlight == 2 && System.nanoTime() < deadline) Thread.yield()
        poller.inFlight shouldBe 1
        job.isCompleted shouldBe false
        release.countDown()
        finish()
        returned.count shouldBe 0L
        callbacks.isEmpty() shouldBe true
    }

    @ParameterizedTest
    @ValueSource(strings = ["claim", "wrapped", "idle", "error", "process", "success", "failure", "suppressed", "child", "vm"])
    fun `nested fatal errors terminate polling without retry or secondary callbacks`(stage: String) {
        val fatal = if (stage == "vm") InternalError() else NoSuchMethodError(stage)
        var claims = 0
        var callbacks = 0
        val work =
            handler({
                if (++claims > 1) throw InternalError("unexpected retry")
                when (stage) {
                    "claim", "vm" -> throw fatal
                    "wrapped" -> throw IllegalStateException("claim failed", fatal)
                    "idle" -> emptyList()
                    "error" -> error("claim failed")
                    else -> listOf(1)
                }
            }, {
                callbacks++
                if (stage == "success") throw fatal
            }, { _, _ ->
                callbacks++
                if (stage == "failure") throw fatal
            }) {
                when (stage) {
                    "process" -> throw fatal
                    "failure" -> error("processing failed")
                    "child" -> CompletableFuture.runAsync { throw fatal }.join()
                    "suppressed" -> throw IllegalStateException("recoverable").apply { addSuppressed(fatal) }
                }
            }
        val broken = BackOff { throw fatal }
        createPoller(
            work,
            single,
            idle = if (stage == "idle") broken else single.createIdleBackoff(),
            errors = if (stage == "error") broken else single.createErrorBackoff(),
        )
        job = poller.start(coordinator)
        finish(fatal)
        claims shouldBe 1
        callbacks shouldBe if (stage in listOf("success", "failure")) 1 else 0
    }

    @Test
    fun `a worker VM error cancels siblings and prevents another claim`() {
        val cause = InternalError("worker failed")
        val entered = CountDownLatch(1)
        var calls = 0
        createPoller(
            handler({
                calls++
                listOf(1, 2)
            }) {
                if (it == 1) {
                    entered.countDown()
                    CountDownLatch(1).await()
                }
                entered.await()
                throw cause
            },
            AdaptivePollerProperties(maxConcurrency = 2, refillThreshold = 1),
        )
        job = poller.start(coordinator)
        finish(cause)
        calls shouldBe 1
    }
}
