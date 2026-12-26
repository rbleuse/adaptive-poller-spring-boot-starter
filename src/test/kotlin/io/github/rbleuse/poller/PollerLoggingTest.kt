package io.github.rbleuse.poller

import io.github.rbleuse.poller.configuration.AdaptivePollerProperties
import io.github.rbleuse.poller.handler.PollingHandler
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.slf4j.MDCContext
import kotlinx.coroutines.withContext
import org.junit.jupiter.api.Test
import org.slf4j.MDC
import org.springframework.util.backoff.FixedBackOff
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

class PollerLoggingTest {
    @Test
    fun `claims inherit the caller MDC and overlapping batches keep their own context through callbacks`() {
        val coordinator = Executors.newSingleThreadExecutor()
        val workers = Executors.newFixedThreadPool(2)
        val parent = mapOf("tenant" to "example")
        val before = mutableListOf<Map<String, String>?>()
        val seen = ConcurrentHashMap<String, Map<String, String>>()
        val second = CountDownLatch(1)
        val properties = AdaptivePollerProperties(maxConcurrency = 2, refillThreshold = 1)
        lateinit var poller: Poller<Int>
        val handler =
            object : PollingHandler<Int> {
                override fun claim(limit: Int): List<Int> {
                    before.add(MDC.getCopyOfContextMap())
                    MDC.put("batch", before.size.toString())
                    return when (before.size) {
                        1 -> {
                            error("retry")
                        }

                        2 -> {
                            emptyList()
                        }

                        3 -> {
                            listOf(1, 2)
                        }

                        else -> {
                            poller.stop()
                            listOf(3)
                        }
                    }
                }

                override fun process(item: Int) {
                    if (item == 1) check(second.await(5, TimeUnit.SECONDS))
                    seen["process$item"] = MDC.getCopyOfContextMap()
                    runBlocking(MDCContext()) {
                        withContext(Dispatchers.Default) { seen["child$item"] = MDC.getCopyOfContextMap() }
                    }
                    if (item == 3) {
                        second.countDown()
                        error("processing")
                    }
                }

                override fun onProcessSuccess(item: Int) {
                    seen["success$item"] = MDC.getCopyOfContextMap()
                    MDC.put("dirty", "yes")
                }

                override fun onProcessFailure(
                    item: Int,
                    cause: Throwable,
                ) {
                    seen["failure$item"] = MDC.getCopyOfContextMap()
                }
            }

        val backoff = FixedBackOff(1, 1)
        poller = Poller(handler, properties, backoff, backoff, workers)
        try {
            coordinator.submit { MDC.put("existing", "value") }.get()
            runBlocking(MDCContext(parent)) { poller.start(coordinator) }
            poller.completion.awaitCompletion()
            poller.failure shouldBe null
            before shouldBe List(4) { parent }
            for (item in 1..3) {
                val batch = parent + ("batch" to if (item == 3) "4" else "3")
                seen["process$item"] shouldBe batch
                seen["child$item"] shouldBe batch
                seen[if (item == 3) "failure3" else "success$item"] shouldBe batch
            }
            coordinator.submit<Map<String, String>> { MDC.getCopyOfContextMap() }.get() shouldBe mapOf("existing" to "value")
            val both = CountDownLatch(2)
            List(2) {
                workers.submit<Map<String, String>?> {
                    both.countDown()
                    check(both.await(5, TimeUnit.SECONDS))
                    MDC.getCopyOfContextMap()
                }
            }.map { it.get() } shouldBe listOf(null, null)
        } finally {
            poller.completion.cancel()
            workers.shutdownNow()
            coordinator.shutdownNow()
        }
    }
}
