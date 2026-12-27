package io.github.rbleuse.poller

import io.github.rbleuse.poller.configuration.AdaptivePollerProperties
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
        lateinit var run: Poller.Run<*>
        val work =
            handler(
                claim = {
                    before.add(MDC.getCopyOfContextMap())
                    MDC.put("batch", before.size.toString())
                    if (before.size == 4) run.stop()
                    when (before.size) {
                        1 -> error("retry")
                        2 -> emptyList()
                        3 -> listOf(1, 2)
                        else -> listOf(3)
                    }
                },
                onSuccess = { item ->
                    seen["success$item"] = MDC.getCopyOfContextMap()
                    MDC.put("dirty", "yes")
                },
                onFailure = { item, _ -> seen["failure$item"] = MDC.getCopyOfContextMap() },
            ) { item ->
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

        val backoff = FixedBackOff(1, 1)
        run = Poller({ work }, properties, backoff, backoff, coordinator, workers) {}.createRun()
        coordinator.submit { MDC.put("existing", "value") }.get()
        val job = runBlocking(MDCContext(parent)) { run.start() }
        try {
            job.awaitCompletion()
            run.failure shouldBe null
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
            job.cancel()
            workers.shutdownNow()
            coordinator.shutdownNow()
        }
    }
}
