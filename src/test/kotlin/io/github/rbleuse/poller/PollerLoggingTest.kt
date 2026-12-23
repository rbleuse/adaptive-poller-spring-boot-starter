package io.github.rbleuse.poller

import ch.qos.logback.classic.LoggerContext
import ch.qos.logback.classic.PatternLayout
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.AppenderBase
import io.github.rbleuse.poller.configuration.AdaptivePollerProperties
import io.github.rbleuse.poller.handler.PollingHandler
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import org.junit.jupiter.api.Test
import org.slf4j.LoggerFactory
import java.util.UUID

class PollerLoggingTest {
    @Test
    fun `Logback renders a distinct log ID for each of two overlapping batches`() =
        runTest {
            val context = LoggerFactory.getILoggerFactory() as LoggerContext
            val layout = PatternLayout()
            layout.context = context
            layout.pattern = "pollId=%X{pollId:--} %msg%nopex"
            layout.start()
            val lines = mutableListOf<String>()
            val appender =
                object : AppenderBase<ILoggingEvent>() {
                    override fun append(event: ILoggingEvent) {
                        lines.add(layout.doLayout(event))
                    }
                }
            appender.context = context
            appender.start()
            val packageLogger = context.getLogger("io.github.rbleuse.poller")
            val logger = LoggerFactory.getLogger(PollerLoggingTest::class.java)
            packageLogger.addAppender(appender)

            try {
                val secondBatchStarted = CompletableDeferred<Unit>()
                val properties = AdaptivePollerProperties(maxConcurrency = 101, refillThreshold = 100)
                lateinit var poller: Poller<Int>
                var claims = 0
                val handler =
                    object : PollingHandler<Int> {
                        override suspend fun claim(limit: Int): List<Int> {
                            val batch = ++claims
                            withContext(Dispatchers.IO) { logger.info("claim {}", batch) }
                            if (batch == 2) poller.stop()
                            val first = (batch - 1) * 100 + 1
                            return (first until first + minOf(limit, 100)).toList()
                        }

                        override suspend fun process(item: Int) {
                            if (item == 1) secondBatchStarted.await()
                            logger.info("process {}", item)
                            if (item == 101) secondBatchStarted.complete(Unit)
                            if (item == 200) error("test processing failure")
                        }

                        override suspend fun onProcessSuccess(item: Int) {
                            logger.info("success {}", item)
                            if (item == 1) error("test callback failure")
                        }

                        override suspend fun onProcessFailure(
                            item: Int,
                            cause: Throwable,
                        ) {
                            logger.info("failure {}", item)
                        }
                    }
                poller = Poller(handler, properties, properties.createIdleBackoff(), properties.createErrorBackoff())
                poller.run()
                logger.info("outside polling")

                val firstId = lines.single { it.endsWith("claim 1") }.substringBefore(' ')
                val secondId = lines.single { it.endsWith("claim 2") }.substringBefore(' ')
                UUID.fromString(firstId.removePrefix("pollId="))
                UUID.fromString(secondId.removePrefix("pollId="))
                (firstId == secondId) shouldBe false
                (lines.indexOf("$secondId process 101") < lines.indexOf("$firstId process 1")) shouldBe true
                val expected =
                    listOf(
                        "$firstId claim 1",
                        "$secondId claim 2",
                        "$firstId onProcessSuccess failed after successful processing",
                        "$secondId failure 200",
                        "pollId=- outside polling",
                    ) +
                        (1..100).flatMap { listOf("$firstId process $it", "$firstId success $it") } +
                        (101..199).flatMap { listOf("$secondId process $it", "$secondId success $it") } +
                        "$secondId process 200"
                lines.sorted() shouldBe expected.sorted()
            } finally {
                packageLogger.detachAppender(appender)
                appender.stop()
                layout.stop()
            }
        }
}
