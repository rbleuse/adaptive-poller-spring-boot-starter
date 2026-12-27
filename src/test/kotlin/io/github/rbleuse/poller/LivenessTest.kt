package io.github.rbleuse.poller

import io.github.rbleuse.poller.handler.PollingHandler
import io.github.rbleuse.poller.trigger.PollingTrigger
import io.kotest.matchers.shouldBe
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.springframework.beans.factory.getBean
import org.springframework.boot.SpringApplication
import org.springframework.boot.WebApplicationType
import org.springframework.boot.availability.ApplicationAvailability
import org.springframework.boot.availability.AvailabilityChangeEvent
import org.springframework.boot.availability.LivenessState
import org.springframework.boot.availability.ReadinessState
import org.springframework.boot.context.event.ApplicationStartedEvent
import org.springframework.context.ApplicationListener
import org.springframework.context.ConfigurableApplicationContext
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class LivenessTest {
    private val events = CopyOnWriteArrayList<LivenessState>()
    private val broken = CountDownLatch(1)
    private val fatal = NoSuchMethodError("fatal")
    private val firstClaim = CountDownLatch(1)

    @Volatile private var fail = false

    private fun launch(
        web: Boolean = false,
        early: Boolean = false,
        vararg args: String,
    ): ConfigurableApplicationContext {
        fail = early
        val handler =
            object : PollingHandler<Int> {
                override fun claim(limit: Int): List<Int> {
                    firstClaim.countDown()
                    if (fail) throw fatal
                    return emptyList()
                }

                override fun process(item: Int) = Unit
            }
        return SpringApplication(AdaptivePollerAutoConfigurationTest.Application::class.java)
            .apply {
                setWebApplicationType(if (web) WebApplicationType.SERVLET else WebApplicationType.NONE)
                setRegisterShutdownHook(false)
                addInitializers(
                    org.springframework.context.ApplicationContextInitializer<ConfigurableApplicationContext> {
                        it.beanFactory.registerSingleton("handler", handler)
                    },
                )
                addListeners(
                    ApplicationListener<org.springframework.context.ApplicationEvent> { event ->
                        if (early && event is ApplicationStartedEvent) check(broken.await(5, TimeUnit.SECONDS))
                        if (event is AvailabilityChangeEvent<*>) {
                            val state = event.state
                            if (state is LivenessState) events.add(state)
                            if (state == LivenessState.BROKEN) broken.countDown()
                        }
                    },
                )
            }.run(
                "--server.port=0",
                "--server.address=127.0.0.1",
                "--management.endpoint.health.probes.enabled=true",
                "--spring.main.banner-mode=off",
                *args,
            )
    }

    private fun ConfigurableApplicationContext.failAfterStartup() {
        firstClaim.await(5, TimeUnit.SECONDS) shouldBe true
        fail = true
        getBean<PollingTrigger>().trigger()
        val run = getBean<PollerControl>().current!!
        getBean<AdaptivePoller>().job!!.awaitCompletion()
        run.failure shouldBe fatal
    }

    @Test
    fun `a real Boot application reports BROKEN without actuator or health`() {
        val paths =
            listOf(
                "org/springframework/boot/health/contributor/Health.class",
                "org/springframework/boot/actuate/endpoint/EndpointId.class",
            )
        paths.forEach { javaClass.classLoader.getResource(it) shouldBe null }
        launch().use {
            val availability = it.getBean<ApplicationAvailability>()
            availability.livenessState shouldBe LivenessState.CORRECT
            it.failAfterStartup()
            availability.livenessState shouldBe LivenessState.BROKEN
            availability.readinessState shouldBe ReadinessState.ACCEPTING_TRAFFIC
        }
        events.toList() shouldBe listOf(LivenessState.CORRECT, LivenessState.BROKEN)
    }

    @Test
    fun `Boot can overwrite an early failure and the ready event restores it`() {
        launch(early = true).use {
            it.getBean<ApplicationAvailability>().livenessState shouldBe LivenessState.BROKEN
            events.toList() shouldBe listOf(LivenessState.BROKEN, LivenessState.CORRECT, LivenessState.BROKEN)
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = [true, false])
    fun `normal shutdown and disabled publication leave Boot healthy`(normal: Boolean) {
        val options = if (normal) emptyArray() else arrayOf("--adaptive-poller.liveness.enabled=false")
        launch(args = options).use {
            firstClaim.await(5, TimeUnit.SECONDS) shouldBe true
            if (!normal) it.failAfterStartup()
            it.getBean<ApplicationAvailability>().livenessState shouldBe LivenessState.CORRECT
        }
        events.toList() shouldBe listOf(LivenessState.CORRECT)
    }

    @Test
    fun `a ready event from a different context cannot replay a failure`() {
        launch().use { parent ->
            parent.failAfterStartup()
            AvailabilityChangeEvent.publish(parent, LivenessState.CORRECT)
            org.springframework.context.support.GenericApplicationContext(parent).use { child ->
                child.refresh()
                child.publishEvent(
                    org.springframework.boot.context.event.ApplicationReadyEvent(
                        SpringApplication(),
                        emptyArray(),
                        child,
                        Duration.ZERO,
                    ),
                )
            }
            events.toList() shouldBe listOf(LivenessState.CORRECT, LivenessState.BROKEN, LivenessState.CORRECT)
        }
    }

    @Tag("actuator")
    @ParameterizedTest
    @ValueSource(booleans = [true, false])
    fun `HTTP liveness changes from 200 to 503 only when enabled`(enabled: Boolean) {
        val options = if (enabled) emptyArray() else arrayOf("--adaptive-poller.liveness.enabled=false")
        launch(web = true, args = options).use {
            val port = it.environment.getRequiredProperty("local.server.port")
            val client = HttpClient.newHttpClient()
            val request =
                HttpRequest
                    .newBuilder(URI("http://127.0.0.1:$port/actuator/health/liveness"))
                    .timeout(Duration.ofSeconds(10))
                    .GET()
                    .build()

            fun status() = client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode()
            status() shouldBe 200
            it.failAfterStartup()
            status() shouldBe if (enabled) 503 else 200
        }
    }
}
