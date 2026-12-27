package io.github.rbleuse.poller

import io.github.rbleuse.poller.handler.PollingHandler
import io.kotest.matchers.shouldBe
import org.junit.jupiter.api.Test
import java.io.IOException

class PollingHandlerTest {
    @Test
    fun `Java and Kotlin handlers work with default or explicit callbacks`() {
        val kotlinHandler =
            object : PollingHandler<String> {
                override fun claim(limit: Int) = listOf("work")

                override fun process(item: String) = Unit
            }

        for (handler in listOf(JavaConsumer(), JavaConsumer.WithCallbacks(), kotlinHandler)) {
            val item = handler.claim(1).single()
            item shouldBe "work"
            handler.process(item)
            handler.onProcessSuccess(item)
            handler.onProcessFailure(item, IOException())
        }
    }

    @Test
    fun `all methods declare Exception and only the callbacks have JVM defaults`() {
        val methods = PollingHandler::class.java.declaredMethods.filterNot { it.isSynthetic }
        methods.map { it.name }.sorted() shouldBe listOf("claim", "onProcessFailure", "onProcessSuccess", "process")
        methods.filter { it.isDefault }.map { it.name }.toSet() shouldBe setOf("onProcessSuccess", "onProcessFailure")
        methods.forEach { it.exceptionTypes.toList() shouldBe listOf(Exception::class.java) }
    }
}
