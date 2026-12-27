package io.github.rbleuse.poller

import io.github.rbleuse.poller.configuration.AdaptivePollerProperties
import io.github.rbleuse.poller.handler.PollingHandler
import io.kotest.matchers.shouldBe
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.springframework.boot.availability.AvailabilityChangeEvent
import org.springframework.boot.availability.LivenessState
import org.springframework.context.support.GenericApplicationContext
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
    private val context =
        GenericApplicationContext().apply {
            addApplicationListener { event ->
                if (event is AvailabilityChangeEvent<*> && event.state == LivenessState.BROKEN) {
                    failures.add(event.source)
                    published.countDown()
                }
            }
            refresh()
        }

    private var lifecycle: AdaptivePoller? = null

    @AfterEach
    fun close() {
        lifecycle?.destroy()
        coordinator.shutdownNow()
        workers.shutdownNow()
        context.close()
    }

    private val control = PollerControl()

    private fun createPoller(
        handler: PollingHandler<Int>,
        properties: AdaptivePollerProperties = AdaptivePollerProperties(),
        executor: Executor = coordinator,
    ) = AdaptivePoller(
        { handler },
        control,
        properties,
        properties.createIdleBackoff(),
        properties.createErrorBackoff(),
        executor,
        workers,
        context,
    ).also { lifecycle = it }

    @ParameterizedTest
    @ValueSource(booleans = [true, false])
    fun `fatal claim or worker failure is visible while a sibling is still cancelling`(failInWorker: Boolean) {
        val started = CountDownLatch(1)
        val cancelling = CountDownLatch(1)
        val finish = CountDownLatch(1)
        val cause = InternalError("fatal polling error")
        val handler =
            object : PollingHandler<Int> {
                override fun claim(limit: Int): List<Int> {
                    if (limit == 2) return listOf(1, 2)
                    check(!failInWorker) { "Unexpected claim after worker failure" }
                    throw cause
                }

                override fun process(item: Int) {
                    if (item == 2) {
                        started.await()
                        if (failInWorker) throw cause
                        return
                    }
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
        val poller = createPoller(handler, properties)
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
            poller.destroy()
        }
    }

    @Test
    fun `destroy cancels a blocked claim without reporting a failure`() {
        val started = CountDownLatch(1)
        val stopped = CountDownLatch(1)
        val handler =
            object : PollingHandler<Int> {
                override fun claim(limit: Int): List<Int> {
                    started.countDown()
                    CountDownLatch(1).await()
                    error("unexpected return")
                }

                override fun process(item: Int) = Unit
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
        failures.isEmpty() shouldBe true
        poller.isRunning shouldBe false
        control.current?.failure shouldBe null
    }

    @Test
    fun `stop waits for the active callback and a new run can process work`() {
        val items = LinkedBlockingQueue(listOf(1, 2))
        val callbacks = LinkedBlockingQueue<Int>()
        val finishFirstCallback = CountDownLatch(1)
        val handler =
            object : PollingHandler<Int> {
                override fun claim(limit: Int) = listOfNotNull(items.poll())

                override fun process(item: Int) = Unit

                override fun onProcessSuccess(item: Int) {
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
                override fun claim(limit: Int): List<Int> {
                    claims.add(Unit)
                    if (failNextClaim.getAndSet(false)) throw cause
                    return emptyList()
                }

                override fun process(item: Int) = Unit
            }
        val poller = createPoller(handler)

        try {
            poller.start()
            claims.poll(5, TimeUnit.SECONDS) shouldBe Unit
            poller.stop()
            poller.isRunning shouldBe false
            control.current?.failure shouldBe cause

            poller.start()
            claims.poll(5, TimeUnit.SECONDS) shouldBe Unit
            control.current?.failure shouldBe null
        } finally {
            poller.destroy()
        }
    }

    @Test
    fun `destroy cancels a queued coordinator and waits for delivery before restart`() {
        var claims = 0
        val handler =
            object : PollingHandler<Int> {
                override fun claim(limit: Int): List<Int> {
                    claims++
                    return emptyList()
                }

                override fun process(item: Int) = Unit
            }
        val queued = LinkedBlockingQueue<Runnable>()
        val poller = createPoller(handler, executor = Executor { queued.add(it) })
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
    @ValueSource(strings = ["startup", "resume", "deadline"])
    fun `coordinator rejection is signalled exactly once`(exit: String) {
        val reject = AtomicBoolean(exit == "startup")
        val executor =
            Executor {
                if (reject.getAndSet(true)) throw RejectedExecutionException()
                coordinator.execute(it)
            }
        val handler =
            object : PollingHandler<Int> {
                override fun claim(limit: Int) = emptyList<Int>()

                override fun process(item: Int) = Unit
            }
        val poller = createPoller(handler, AdaptivePollerProperties(maxConcurrency = 1), executor)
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
        context.addApplicationListener {
            if (it is AvailabilityChangeEvent<*>) error("broken listener")
        }
        val fatal = NoSuchMethodError("callback")
        var claims = 0
        val handler =
            object : PollingHandler<Int> {
                override fun claim(limit: Int) = listOf(++claims)

                override fun process(item: Int) {
                    check(success)
                }

                override fun onProcessSuccess(item: Int): Unit = throw fatal

                override fun onProcessFailure(
                    item: Int,
                    cause: Throwable,
                ): Unit = throw fatal
            }
        val poller = createPoller(handler, AdaptivePollerProperties(maxConcurrency = 1))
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
        val handler =
            object : PollingHandler<Int> {
                override fun claim(limit: Int): List<Int> =
                    when (++calls) {
                        1 -> {
                            throw InterruptedException("client interrupted")
                        }

                        2 -> {
                            Thread.currentThread().interrupt()
                            listOf(1)
                        }

                        else -> {
                            emptyList()
                        }
                    }

                override fun process(item: Int) = error("item")

                override fun onProcessFailure(
                    item: Int,
                    cause: Throwable,
                ) {
                    failed.countDown()
                    error("callback")
                }
            }
        val properties =
            AdaptivePollerProperties(errorBackoff = AdaptivePollerProperties.Backoff(initialInterval = java.time.Duration.ofMillis(1)))
        val poller = createPoller(handler, properties)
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
        val handler =
            object : PollingHandler<Int> {
                override fun claim(limit: Int): List<Int> {
                    calls.incrementAndGet()
                    claimed.countDown()
                    return emptyList()
                }

                override fun process(item: Int) = Unit
            }
        val idle =
            AdaptivePollerProperties.Backoff(
                type = AdaptivePollerProperties.Strategy.FIXED,
                initialInterval = java.time.Duration.ofMinutes(1),
            )
        val poller = createPoller(handler, AdaptivePollerProperties(idleBackoff = idle))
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
    fun `a blocking liveness listener cannot delay sibling interruption`() {
        val started = CountDownLatch(1)
        val interrupted = CountDownLatch(1)
        val releaseListener = CountDownLatch(1)
        context.addApplicationListener { event ->
            if (event is AvailabilityChangeEvent<*> && event.state == LivenessState.BROKEN) {
                releaseListener.await()
            }
        }
        val handler =
            object : PollingHandler<Int> {
                override fun claim(limit: Int) = listOf(1, 2)

                override fun process(item: Int) {
                    if (item == 2) {
                        started.await()
                        throw InternalError("fatal")
                    }
                    started.countDown()
                    try {
                        CountDownLatch(1).await()
                    } catch (_: InterruptedException) {
                        interrupted.countDown()
                    }
                }
            }
        val poller = createPoller(handler, AdaptivePollerProperties(maxConcurrency = 2))
        poller.start()
        try {
            published.await(5, TimeUnit.SECONDS) shouldBe true
            interrupted.await(5, TimeUnit.SECONDS) shouldBe true
        } finally {
            releaseListener.countDown()
            poller.destroy()
        }
        poller.job!!.awaitCompletion()
    }

    @Test
    fun `a second fatal error during interruption cannot replace or republish the first`() {
        val first = InternalError("first")
        val running = CountDownLatch(1)
        val handler =
            object : PollingHandler<Int> {
                override fun claim(limit: Int) = listOf(1, 2)

                override fun process(item: Int) {
                    if (item == 2) {
                        running.await()
                        throw first
                    }
                    try {
                        running.countDown()
                        CountDownLatch(1).await()
                    } finally {
                        throw NoSuchMethodError("second")
                    }
                }
            }
        val poller = createPoller(handler, AdaptivePollerProperties(maxConcurrency = 2))
        poller.start()
        val run = control.current!!
        poller.job!!.awaitCompletion()
        run.failure shouldBe first
        failures.toList() shouldBe listOf(first)
        run.inFlight shouldBe 0
    }
}
