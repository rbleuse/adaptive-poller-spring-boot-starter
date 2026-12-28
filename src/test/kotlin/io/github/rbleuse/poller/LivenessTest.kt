package io.github.rbleuse.poller

import io.github.rbleuse.poller.trigger.PollingTrigger
import io.kotest.matchers.shouldBe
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
import org.springframework.boot.context.event.ApplicationReadyEvent
import org.springframework.boot.context.event.ApplicationStartedEvent
import org.springframework.context.ApplicationEvent
import org.springframework.context.ApplicationListener
import org.springframework.context.ConfigurableApplicationContext
import org.springframework.context.PayloadApplicationEvent
import org.springframework.context.support.GenericApplicationContext
import java.time.Duration
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class LivenessTest {
    private val events = CopyOnWriteArrayList<LivenessState>()
    private val failures = CopyOnWriteArrayList<PollerFailedEvent>()
    private val fatal = NoSuchMethodError("fatal")
    private val firstClaim = CountDownLatch(1)

    @Volatile private var fail = false

    private fun launch(
        early: Boolean = false,
        enabled: Boolean? = null,
    ): ConfigurableApplicationContext {
        fail = early
        val options = enabled?.let { arrayOf("--adaptive-poller.liveness.enabled=$it") } ?: emptyArray()
        val work =
            handler(claim = {
                firstClaim.countDown()
                if (fail) throw fatal
                emptyList()
            })
        return SpringApplication(PollerTestApplication::class.java)
            .apply {
                setWebApplicationType(WebApplicationType.NONE)
                setRegisterShutdownHook(false)
                addInitializers({ it.beanFactory.registerSingleton("handler", work) })
                addListeners(
                    ApplicationListener<ApplicationEvent> { event ->
                        if (early && event is ApplicationStartedEvent) {
                            // Let the poller finish publishing BROKEN before Boot publishes CORRECT.
                            checkNotNull(event.applicationContext.getBean<AdaptivePoller>().job).awaitCompletion()
                        }
                        if (event is PayloadApplicationEvent<*>) {
                            (event.payload as? PollerFailedEvent)?.let(failures::add)
                        }
                        if (event is AvailabilityChangeEvent<*>) {
                            val state = event.state
                            if (state is LivenessState) events.add(state)
                        }
                    },
                )
            }.run("--spring.main.banner-mode=off", *options)
    }

    private fun ConfigurableApplicationContext.failAfterStartup() {
        firstClaim.await(5, TimeUnit.SECONDS) shouldBe true
        fail = true
        getBean<PollingTrigger>().trigger()
        val run = getBean<PollerControl>().current!!
        getBean<AdaptivePoller>().job!!.awaitCompletion()
        run.failure shouldBe fatal
        failures.toList() shouldBe listOf(PollerFailedEvent(run, fatal))
    }

    @ParameterizedTest
    @ValueSource(booleans = [true, false])
    fun `Boot only publishes BROKEN when enabled even without Actuator`(enabled: Boolean) {
        val paths =
            listOf(
                "org/springframework/boot/health/contributor/Health.class",
                "org/springframework/boot/actuate/endpoint/EndpointId.class",
            )
        paths.forEach { javaClass.classLoader.getResource(it) shouldBe null }
        launch(enabled = enabled).use {
            it.getBeansOfType(PollerLivenessListener::class.java).isNotEmpty() shouldBe enabled
            val availability = it.getBean<ApplicationAvailability>()
            availability.livenessState shouldBe LivenessState.CORRECT
            it.failAfterStartup()
            availability.livenessState shouldBe if (enabled) LivenessState.BROKEN else LivenessState.CORRECT
            availability.readinessState shouldBe ReadinessState.ACCEPTING_TRAFFIC
        }
        events.toList() shouldBe if (enabled) listOf(LivenessState.CORRECT, LivenessState.BROKEN) else listOf(LivenessState.CORRECT)
    }

    @Test
    fun `Boot can overwrite an early failure and the ready event restores it`() {
        launch(early = true).use {
            it.getBean<ApplicationAvailability>().livenessState shouldBe LivenessState.BROKEN
            events.toList() shouldBe listOf(LivenessState.BROKEN, LivenessState.CORRECT, LivenessState.BROKEN)
        }
    }

    @Test
    fun `normal shutdown leaves liveness untouched`() {
        launch().use { firstClaim.await(5, TimeUnit.SECONDS) shouldBe true }
        events.toList() shouldBe listOf(LivenessState.CORRECT)
    }

    @Test
    fun `a delayed failure from a previous run does not break the current run`() {
        launch().use { context ->
            context.failAfterStartup()
            val previous = failures.single()
            fail = false
            context.getBean<AdaptivePoller>().start()
            AvailabilityChangeEvent.publish(context, LivenessState.CORRECT)

            context.publishEvent(previous)

            context.getBean<ApplicationAvailability>().livenessState shouldBe LivenessState.CORRECT
            events.toList() shouldBe listOf(LivenessState.CORRECT, LivenessState.BROKEN, LivenessState.CORRECT)
        }
    }

    @Test
    fun `a ready event from a different context cannot replay a failure`() {
        launch().use { parent ->
            parent.failAfterStartup()
            AvailabilityChangeEvent.publish(parent, LivenessState.CORRECT)
            GenericApplicationContext(parent).use { child ->
                child.refresh()
                child.publishEvent(
                    ApplicationReadyEvent(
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
}
