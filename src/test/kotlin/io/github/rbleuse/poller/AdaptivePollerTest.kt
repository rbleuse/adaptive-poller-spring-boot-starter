package io.github.rbleuse.poller

import io.github.rbleuse.poller.configuration.AdaptivePollerProperties
import io.github.rbleuse.poller.handler.PollingHandler
import io.kotest.matchers.shouldBe
import io.mockk.every
import io.mockk.mockk
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.springframework.boot.availability.AvailabilityChangeEvent
import org.springframework.boot.availability.LivenessState
import org.springframework.context.ApplicationContext
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executor
import java.util.concurrent.Executors
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

class AdaptivePollerTest {
    private val failures = CopyOnWriteArrayList<Any>()
    private val published = CountDownLatch(1)

    private val workers = Executors.newFixedThreadPool(2)
    private val coordinator = Executors.newSingleThreadExecutor()
    private var onBroken: () -> Unit = {}
    private val context = mockk<ApplicationContext>()

    init {
        every { context.publishEvent(any<AvailabilityChangeEvent<*>>()) } answers {
            val event = firstArg<AvailabilityChangeEvent<*>>()
            if (event.state == LivenessState.BROKEN) {
                failures.add(event.source)
                published.countDown()
                onBroken()
            }
        }
    }

    private var lifecycle: AdaptivePoller? = null

    @AfterEach
    fun close() {
        lifecycle?.destroy()
        coordinator.shutdownNow()
        workers.shutdownNow()
    }

    private val control = PollerControl()

    private fun createPoller(
        handler: PollingHandler<Int>,
        properties: AdaptivePollerProperties = AdaptivePollerProperties(),
        executor: Executor = coordinator,
        workerExecutor: Executor = workers,
    ) = AdaptivePoller(
        { handler },
        control,
        properties,
        properties.createIdleBackoff(),
        properties.createErrorBackoff(),
        executor,
        workerExecutor,
        context,
    ).also { lifecycle = it }

    @ParameterizedTest
    @ValueSource(booleans = [true, false])
    fun `fatal claim or worker failure is visible while a sibling is still cancelling`(failInWorker: Boolean) {
        val started = CountDownLatch(1)
        val cancelling = CountDownLatch(1)
        val finish = CountDownLatch(1)
        val cause = InternalError("fatal polling error")
        var claims = 0
        val work =
            handler(claim = {
                if (++claims > 1) throw cause
                listOf(1, 2)
            }) { item ->
                if (item == 2) {
                    started.await()
                    if (failInWorker) throw cause
                } else {
                    try {
                        started.countDown()
                        CountDownLatch(1).await()
                        error("unexpected return")
                    } finally {
                        cancelling.countDown()
                        finish.await(5, TimeUnit.SECONDS)
                    }
                }
            }
        val properties = AdaptivePollerProperties(maxConcurrency = 2, refillThreshold = 1)
        val poller = createPoller(work, properties)
        try {
            poller.start()
            cancelling.await(5, TimeUnit.SECONDS) shouldBe true
            poller.isRunning shouldBe true
            control.current?.failure shouldBe cause
            published.await(5, TimeUnit.SECONDS) shouldBe true
            failures.toList() shouldBe listOf(cause)
            val draining = control.current
            poller.start()
            control.current shouldBe draining
        } finally {
            finish.countDown()
        }
        poller.job!!.awaitCompletion()
        claims shouldBe if (failInWorker) 1 else 2
        poller.inFlight shouldBe 0
        poller.isRunning shouldBe false
    }

    @Test
    fun `destroy cancels a blocked claim without reporting a failure`() {
        val started = CountDownLatch(1)
        val stopped = CountDownLatch(1)
        val work =
            handler(claim = {
                started.countDown()
                CountDownLatch(1).await()
                error("unexpected return")
            })
        val poller = createPoller(work)
        poller.start()
        started.await(5, TimeUnit.SECONDS) shouldBe true
        poller.stop { stopped.countDown() }
        poller.destroy()

        stopped.await(5, TimeUnit.SECONDS) shouldBe true
        failures.isEmpty() shouldBe true
        poller.isRunning shouldBe false
        control.current?.failure shouldBe null
    }

    @Test
    fun `stop waits for the active callback and a new run can process work`() {
        val items = LinkedBlockingQueue(listOf(1, 2))
        val callbacks = LinkedBlockingQueue<Int>()
        val finishFirstCallback = CountDownLatch(1)
        val work =
            handler(
                claim = { listOfNotNull(items.poll()) },
                onSuccess = {
                    callbacks.add(it)
                    if (it == 1) finishFirstCallback.await()
                },
            )
        val properties = AdaptivePollerProperties(maxConcurrency = 1)
        val poller = createPoller(work, properties)

        poller.start()
        callbacks.poll(5, TimeUnit.SECONDS) shouldBe 1

        val stopped = CountDownLatch(1)
        poller.stop { stopped.countDown() }
        poller.start()
        val stoppedAgain = CountDownLatch(1)
        poller.stop { stoppedAgain.countDown() }
        val blocking = CompletableFuture.runAsync { poller.stop() }
        poller.isRunning shouldBe true
        stoppedAgain.count shouldBe 1L
        blocking.isDone shouldBe false
        stopped.count shouldBe 1L
        finishFirstCallback.countDown()
        stopped.await(5, TimeUnit.SECONDS) shouldBe true
        stoppedAgain.await(5, TimeUnit.SECONDS) shouldBe true
        blocking.get(5, TimeUnit.SECONDS)
        val immediate = AtomicInteger()
        poller.stop { immediate.incrementAndGet() }
        immediate.get() shouldBe 1
        poller.isRunning shouldBe false
        control.current?.failure shouldBe null
        poller.inFlight shouldBe 0
        callbacks.isEmpty() shouldBe true

        poller.start()
        callbacks.poll(5, TimeUnit.SECONDS) shouldBe 2
    }

    @Test
    fun `a failure that terminates the loop is visible until the next run`() {
        val claims = LinkedBlockingQueue<Unit>()
        val failNextClaim = AtomicBoolean(true)
        val cause = StackOverflowError("Fatal claim")
        val work =
            handler(claim = {
                claims.add(Unit)
                if (failNextClaim.getAndSet(false)) throw cause
                emptyList()
            })
        val poller = createPoller(work)

        poller.start()
        claims.poll(5, TimeUnit.SECONDS) shouldBe Unit
        poller.job!!.awaitCompletion()
        poller.isRunning shouldBe false
        control.current?.failure shouldBe cause

        poller.start()
        claims.poll(5, TimeUnit.SECONDS) shouldBe Unit
        control.current?.failure shouldBe null
    }

    @Test
    fun `destroy cancels a queued coordinator and waits for delivery before restart`() {
        var claims = 0
        val work =
            handler(claim = {
                claims++
                emptyList()
            })
        val queued = LinkedBlockingQueue<Runnable>()
        val poller = createPoller(work, executor = Executor { queued.add(it) })
        poller.start()
        poller.destroy()
        poller.isRunning shouldBe true
        poller.start()
        queued.size shouldBe 1
        queued.remove().run()
        claims shouldBe 0
        poller.isRunning shouldBe false
        failures.isEmpty() shouldBe true
    }

    @ParameterizedTest
    @ValueSource(booleans = [true, false])
    fun `a task decoration failure stops the run and releases all slots`(failWorker: Boolean) {
        val cause = IllegalStateException("task decoration")
        val failResume = AtomicBoolean()
        val poller =
            createPoller(
                handler(claim = { if (failWorker) listOf(1) else emptyList() }),
                executor =
                    Executor {
                        if (failResume.get()) throw cause
                        coordinator.execute(it)
                    },
                workerExecutor = Executor { throw cause },
            )
        poller.start()
        if (!failWorker) {
            coordinator.submit {}.get(5, TimeUnit.SECONDS)
            failResume.set(true)
            control.trigger()
        }
        published.await(5, TimeUnit.SECONDS) shouldBe true
        poller.job!!.awaitCompletion()
        failures.toList() shouldBe listOf(cause)
        poller.inFlight shouldBe 0
        poller.isRunning shouldBe false
    }

    @ParameterizedTest
    @ValueSource(strings = ["startup", "resume", "deadline"])
    fun `coordinator rejection is signalled exactly once`(exit: String) {
        val reject = AtomicBoolean(exit == "startup")
        val executor =
            Executor {
                if (reject.getAndSet(true)) throw RejectedExecutionException()
                coordinator.execute(it)
            }
        val poller = createPoller(handler(), executor = executor)
        poller.start()
        val run = control.current!!
        if (exit == "resume") {
            coordinator.submit {}.get(5, TimeUnit.SECONDS)
            control.trigger()
        }
        poller.job!!.awaitCompletion()
        published.await(5, TimeUnit.SECONDS) shouldBe true
        failures.toList() shouldBe listOf(run.failure)
        poller.inFlight shouldBe 0
        poller.isRunning shouldBe false
    }

    @ParameterizedTest
    @ValueSource(booleans = [true, false])
    fun `a fatal callback survives publication errors and prevents new work`(success: Boolean) {
        onBroken = { error("broken listener") }
        val fatal = NoSuchMethodError("callback")
        var claims = 0
        val work =
            handler(
                claim = { listOf(++claims) },
                onSuccess = { throw fatal },
                onFailure = { _, _ -> throw fatal },
            ) { check(success) }
        val poller = createPoller(work, AdaptivePollerProperties(maxConcurrency = 1))
        poller.start()
        poller.job!!.awaitCompletion()
        claims shouldBe 1
        control.current?.failure shouldBe fatal
        failures.toList() shouldBe listOf(fatal)
        poller.inFlight shouldBe 0
    }

    @Test
    fun `a client interruption and recoverable item and callback failures leave liveness untouched`() {
        val failed = CountDownLatch(1)
        var calls = 0
        val work =
            handler(
                claim = {
                    if (++calls == 1) throw InterruptedException("client interrupted")
                    if (calls > 2) return@handler emptyList()
                    Thread.currentThread().interrupt()
                    listOf(1)
                },
                onFailure = { _, _ ->
                    failed.countDown()
                    error("callback")
                },
            ) { error("item") }
        val properties =
            AdaptivePollerProperties(errorBackoff = AdaptivePollerProperties.Backoff(initialInterval = Duration.ofMillis(1)))
        val poller = createPoller(work, properties)
        poller.start()
        failed.await(5, TimeUnit.SECONDS) shouldBe true
        poller.stop()
        failures.isEmpty() shouldBe true
        control.current?.failure shouldBe null
    }

    @Test
    fun `stop wakes an idle coordinator and invokes each callback once`() {
        val claimed = CountDownLatch(1)
        val calls = AtomicInteger()
        val work =
            handler(claim = {
                calls.incrementAndGet()
                claimed.countDown()
                emptyList()
            })
        val idle =
            AdaptivePollerProperties.Backoff(
                type = AdaptivePollerProperties.Strategy.FIXED,
                initialInterval = Duration.ofMinutes(1),
            )
        val poller = createPoller(work, AdaptivePollerProperties(idleBackoff = idle))
        val stops = AtomicInteger()
        poller.stop { stops.incrementAndGet() }
        stops.get() shouldBe 1
        poller.start()
        claimed.await(5, TimeUnit.SECONDS) shouldBe true
        // The sole coordinator thread is available to service another task during the idle wait.
        coordinator.submit<Int> { calls.get() }.get(5, TimeUnit.SECONDS) shouldBe 1
        val done = CountDownLatch(1)
        poller.stop {
            stops.incrementAndGet()
            done.countDown()
        }
        done.await(5, TimeUnit.SECONDS) shouldBe true
        poller.stop { stops.incrementAndGet() }
        poller.stop()
        stops.get() shouldBe 3
        calls.get() shouldBe 1
        failures.isEmpty() shouldBe true
    }

    @Test
    fun `a fatal error interrupts siblings before publishing and a second failure is ignored`() {
        val first = InternalError("first")
        val started = CountDownLatch(1)
        val interrupted = CountDownLatch(1)
        val releaseListener = CountDownLatch(1)
        onBroken = { releaseListener.await() }
        val work =
            handler(claim = { listOf(1, 2) }) { item ->
                if (item == 2) {
                    started.await()
                    throw first
                }
                started.countDown()
                try {
                    CountDownLatch(1).await()
                } catch (_: InterruptedException) {
                    interrupted.countDown()
                    throw NoSuchMethodError("second")
                }
            }
        val poller = createPoller(work, AdaptivePollerProperties(maxConcurrency = 2))
        poller.start()
        try {
            published.await(5, TimeUnit.SECONDS) shouldBe true
            interrupted.await(5, TimeUnit.SECONDS) shouldBe true
        } finally {
            releaseListener.countDown()
        }
        poller.job!!.awaitCompletion()
        control.current?.failure shouldBe first
        failures.toList() shouldBe listOf(first)
        poller.inFlight shouldBe 0
    }
}
