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
                val properties = AdaptivePollerProperties(maxConcurrency = 2, refillThreshold = 1)
                lateinit var poller: Poller<Int>
                var claims = 0
                val handler =
                    object : PollingHandler<Int> {
                        override suspend fun claim(limit: Int): List<Int> {
                            val batch = ++claims
                            withContext(Dispatchers.IO) { logger.info("claim {}", batch) }
                            if (batch == 1) return listOf(1, 2)
                            poller.stop()
                            return listOf(3)
                        }

                        override suspend fun process(item: Int) {
                            if (item == 1) secondBatchStarted.await()
                            logger.info("process {}", item)
                            if (item == 3) {
                                secondBatchStarted.complete(Unit)
                                error("test processing failure")
                            }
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
                (lines.indexOf("$secondId process 3") < lines.indexOf("$firstId process 1")) shouldBe true
                val expected =
                    listOf(
                        "$firstId claim 1",
                        "$firstId process 1",
                        "$firstId success 1",
                        "$firstId onProcessSuccess failed after successful processing",
                        "$firstId process 2",
                        "$firstId success 2",
                        "$secondId claim 2",
                        "$secondId process 3",
                        "$secondId failure 3",
                        "pollId=- outside polling",
                    )
                lines.sorted() shouldBe expected.sorted()
            } finally {
                packageLogger.detachAppender(appender)
                appender.stop()
                layout.stop()
            }
        }
}
