package io.github.rbleuse.poller

import io.github.rbleuse.poller.configuration.AdaptivePollerProperties
import io.github.rbleuse.poller.handler.PollingHandler
import io.github.rbleuse.poller.status.PollingStatus
import io.github.rbleuse.poller.trigger.PollingTrigger
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldContain
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Job
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.job
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.springframework.beans.BeansException
import org.springframework.beans.factory.DisposableBean
import org.springframework.boot.autoconfigure.EnableAutoConfiguration
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.test.context.FilteredClassLoader
import org.springframework.boot.test.util.TestPropertyValues
import org.springframework.context.SmartLifecycle
import org.springframework.context.annotation.AnnotationConfigApplicationContext
import org.springframework.context.annotation.Configuration
import org.springframework.context.support.DefaultLifecycleProcessor
import org.springframework.util.backoff.BackOff
import org.springframework.util.backoff.BackOffExecution
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.function.Supplier

class StarterIntegrationTest {
    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    class Application

    @SpringBootApplication(scanBasePackageClasses = [AdaptivePoller::class], proxyBeanMethods = false)
    class ScanningApplication

    class WorkNotifications(
        val trigger: PollingTrigger?,
    )

    private fun context(
        vararg values: String,
        setup: AnnotationConfigApplicationContext.() -> Unit = {},
    ) = AnnotationConfigApplicationContext().apply {
        TestPropertyValues
            .of(
                "adaptive-poller.poll-interval=1m",
                "adaptive-poller.idle-backoff.type=fixed",
                "adaptive-poller.idle-backoff.initial-interval=1m",
                *values,
            ).applyTo(this)
        register(Application::class.java)
        setup()
        refresh()
    }

    private fun AnnotationConfigApplicationContext.disableShutdownWait() {
        registerBean(
            "lifecycleProcessor",
            DefaultLifecycleProcessor::class.java,
            Supplier { DefaultLifecycleProcessor().apply { setTimeoutPerShutdownPhase(0L) } },
        )
    }

    class IdleHandler : PollingHandler<Int> {
        override suspend fun claim(limit: Int): List<Int> = emptyList()

        override suspend fun process(item: Int) = Unit
    }

    class DirectTriggerHandler(
        val trigger: PollingTrigger,
    ) : PollingHandler<Int> by IdleHandler()

    class TriggerService(
        val trigger: PollingTrigger,
    )

    class IndirectTriggerHandler(
        val service: TriggerService,
    ) : PollingHandler<Int> by IdleHandler()

    @Test
    fun `a handler can inject the trigger directly`() {
        context { register(DirectTriggerHandler::class.java) }.use { ctx ->
            ctx.getBean(DirectTriggerHandler::class.java).trigger shouldBe ctx.getBean(PollingTrigger::class.java)
        }
    }

    @Test
    fun `a handler can inject a service that needs the trigger`() {
        context { register(IndirectTriggerHandler::class.java, TriggerService::class.java) }.use { ctx ->
            ctx.getBean(IndirectTriggerHandler::class.java).service.trigger shouldBe ctx.getBean(PollingTrigger::class.java)
        }
    }

    class ManagedHandler(
        val trigger: PollingTrigger,
        val status: PollingStatus,
    ) : PollingHandler<Int>,
        SmartLifecycle,
        DisposableBean {
        val processing = CountDownLatch(1)
        val release = CompletableDeferred<Unit>()
        val events = LinkedBlockingQueue<String>()
        private var running = false
        private var worker: Job? = null

        override fun getPhase() = 0

        override fun isRunning() = running

        override fun start() {
            events.add("start")
            running = true
        }

        override fun stop() {
            events.add("stop")
            running = false
        }

        override fun destroy() {
            events.add(if (worker?.isCancelled == true) "cancelled" else "destroy")
        }

        override suspend fun claim(limit: Int): List<Int> {
            events.add("claim")
            return listOf(1)
        }

        override suspend fun process(item: Int) {
            worker = currentCoroutineContext().job
            processing.countDown()
            release.await()
        }

        override suspend fun onProcessSuccess(item: Int) {
            events.add("ack")
        }
    }

    @Test
    fun `a lifecycle handler can inject the trigger and status and stays open through acknowledgment`() {
        val ctx =
            context("adaptive-poller.max-concurrency=1") {
                register(ManagedHandler::class.java)
            }
        val handler = ctx.getBean(ManagedHandler::class.java)
        ctx.use {
            handler.processing.await(5, TimeUnit.SECONDS) shouldBe true
            // Release the worker in the poller's phase, before Spring stops the handler in phase zero.
            ctx.beanFactory.registerSingleton(
                "releaseWorker",
                object : SmartLifecycle {
                    override fun start() = Unit

                    override fun isRunning() = true

                    override fun stop() {
                        handler.release.complete(Unit)
                    }
                },
            )
            ctx.beanFactory.registerDependentBean("releaseWorker", "adaptivePoller")
        }
        handler.events.toList() shouldBe listOf("start", "claim", "ack", "stop", "destroy")
    }

    @Test
    fun `after a shutdown timeout destruction cancels the worker before destroying its handler`() {
        val ctx =
            context("adaptive-poller.max-concurrency=1") {
                register(ManagedHandler::class.java)
                disableShutdownWait()
            }
        val handler = ctx.getBean(ManagedHandler::class.java)
        ctx.use { handler.processing.await(5, TimeUnit.SECONDS) shouldBe true }
        handler.events.last() shouldBe "cancelled"
    }

    @Test
    fun `restarting polling resolves a fresh prototype handler`() {
        val claims = LinkedBlockingQueue<PollingHandler<Int>>()
        context {
            registerBean(
                "handler",
                PollingHandler::class.java,
                Supplier {
                    object : PollingHandler<Int> {
                        override suspend fun claim(limit: Int): List<Int> {
                            claims.add(this)
                            return emptyList()
                        }

                        override suspend fun process(item: Int) = Unit
                    }
                },
            )
            getBeanDefinition("handler").scope = "prototype"
        }.use { ctx ->
            val poller = ctx.getBean(AdaptivePoller::class.java)
            val first = checkNotNull(claims.poll(5, TimeUnit.SECONDS))
            poller.stop()
            claims.clear()

            poller.start()
            val second = checkNotNull(claims.poll(5, TimeUnit.SECONDS))
            (second !== first) shouldBe true
        }
    }

    @Test
    fun `a child context only starts a poller for its own handler`() {
        context { register(IdleHandler::class.java) }.use { root ->
            context { parent = root }.use { child ->
                child.containsLocalBean("adaptivePoller") shouldBe false
                child.getBean(PollingTrigger::class.java) shouldBe root.getBean(PollingTrigger::class.java)
            }
            context {
                parent = root
                register(KotlinConsumer::class.java, SimpleMeterRegistry::class.java)
            }.use { child ->
                child.getBean(KotlinConsumer::class.java).firstClaim.await(5, TimeUnit.SECONDS) shouldBe true
                child.containsLocalBean("adaptivePollerIdleBackOff") shouldBe true
                child.containsLocalBean("adaptivePollerErrorBackOff") shouldBe true
            }
        }
    }

    @Test
    fun `resolving a local handler leaves lazy parent handlers untouched`() {
        AnnotationConfigApplicationContext().use { root ->
            root.registerBean("parentHandler", IdleHandler::class.java, Supplier { IdleHandler() })
            root.getBeanDefinition("parentHandler").isLazyInit = true
            root.refresh()
            context {
                parent = root
                register(IdleHandler::class.java)
            }.use {
                root.beanFactory.containsSingleton("parentHandler") shouldBe false
            }
        }
    }

    class KotlinConsumer(
        private val registry: SimpleMeterRegistry,
    ) : PollingHandler<Int> {
        val firstClaim = CountDownLatch(1)
        val items = LinkedBlockingQueue<Int>()
        val processed = LinkedBlockingQueue<Int>()
        val acknowledgements = LinkedBlockingQueue<Pair<Int, Double>>()

        override suspend fun claim(limit: Int): List<Int> {
            val batch = listOfNotNull(items.poll())
            firstClaim.countDown()
            return batch
        }

        override suspend fun process(item: Int) {
            processed.add(item * 2)
        }

        override suspend fun onProcessSuccess(item: Int) {
            val inFlight = registry.get("adaptive.poller.in.flight").gauge().value()
            acknowledgements.add(item to inFlight)
        }
    }

    @Test
    fun `a Spring notification leads to an acknowledged item and records the occupied slot`() {
        context("adaptive-poller.min-wake-interval=25ms") {
            register(KotlinConsumer::class.java, SimpleMeterRegistry::class.java, WorkNotifications::class.java)
        }.use { ctx ->
            ctx.getBean(AdaptivePollerProperties::class.java).minWakeInterval shouldBe Duration.ofMillis(25)
            val handler = ctx.getBean(KotlinConsumer::class.java)
            handler.firstClaim.await(5, TimeUnit.SECONDS) shouldBe true
            handler.items.add(42)
            checkNotNull(ctx.getBean(WorkNotifications::class.java).trigger).trigger()
            handler.acknowledgements.poll(5, TimeUnit.SECONDS) shouldBe (42 to 1.0)
            handler.processed.poll() shouldBe 84
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `empty and failed claims use the matching named policy without Micrometer`(claimFails: Boolean) {
        val appliedPolicies = LinkedBlockingQueue<String>()

        fun observedPolicy(name: String) =
            BackOff {
                appliedPolicies.add(name)
                BackOffExecution { 60_000L }
            }

        val handler =
            object : PollingHandler<Int> {
                override suspend fun claim(limit: Int): List<Int> {
                    check(!claimFails) { "claim failed" }
                    return emptyList()
                }

                override suspend fun process(item: Int) = Unit
            }

        FilteredClassLoader("io.micrometer.core").use { loader ->
            context {
                classLoader = loader
                registerBean("handler", PollingHandler::class.java, Supplier { handler })
                registerBean("adaptivePollerIdleBackOff", BackOff::class.java, Supplier { observedPolicy("idle") })
                registerBean("adaptivePollerErrorBackOff", BackOff::class.java, Supplier { observedPolicy("error") })
            }.use { ctx ->
                ctx.containsBean("adaptivePollerMetrics") shouldBe false
                val expectedPolicy = if (claimFails) "error" else "idle"
                appliedPolicies.poll(5, TimeUnit.SECONDS) shouldBe expectedPolicy
            }
        }
    }

    @Test
    fun `no handler means no dispatcher`() {
        context().use { it.getBeansOfType(PollingTrigger::class.java).isEmpty() shouldBe true }
    }

    @ParameterizedTest
    @ValueSource(strings = ["false", "off", "no", "0", "on", "yes", "1"])
    fun `false and unsupported values leave the dispatcher disabled`(enabled: String) {
        context("adaptive-poller.enabled=$enabled") {
            register(IdleHandler::class.java, WorkNotifications::class.java)
        }.use {
            it.getBean(WorkNotifications::class.java).trigger shouldBe null
        }
    }

    @Test
    fun `true enables the dispatcher`() {
        context("adaptive-poller.enabled=true") {
            register(IdleHandler::class.java)
        }.use {
            it.getBeansOfType(PollingTrigger::class.java).size shouldBe 1
            it.getBean(PollingStatus::class.java).failure shouldBe null
        }
    }

    @Test
    fun `the previous auto-configuration name still works in exclusions`() {
        context("spring.autoconfigure.exclude=io.github.rbleuse.poller.AdaptivePollerAutoConfiguration") {
            register(IdleHandler::class.java)
        }.use { it.getBeansOfType(PollingTrigger::class.java).isEmpty() shouldBe true }
    }

    @Test
    fun `component scanning does not load metrics when the poller is disabled`() {
        AnnotationConfigApplicationContext().use { ctx ->
            TestPropertyValues.of("adaptive-poller.enabled=false").applyTo(ctx)
            ctx.register(ScanningApplication::class.java, IdleHandler::class.java, SimpleMeterRegistry::class.java)
            ctx.refresh()

            ctx.getBeansOfType(PollingTrigger::class.java).isEmpty() shouldBe true
            ctx.containsBean("adaptivePollerMetrics") shouldBe false
        }
    }

    class SuspendedClaimHandler : PollingHandler<Int> {
        val started = CountDownLatch(1)
        val cancelled = CountDownLatch(1)

        override suspend fun claim(limit: Int): List<Int> {
            started.countDown()
            try {
                awaitCancellation()
            } finally {
                cancelled.countDown()
            }
        }

        override suspend fun process(item: Int) = Unit
    }

    @Test
    fun `closing the context cancels an outstanding claim after the graceful phase`() {
        val handler = SuspendedClaimHandler()
        lateinit var poller: AdaptivePoller
        lateinit var status: PollingStatus
        context {
            registerBean("handler", SuspendedClaimHandler::class.java, Supplier { handler })
            disableShutdownWait()
        }.use {
            poller = it.getBean(AdaptivePoller::class.java)
            status = it.getBean(PollingStatus::class.java)
            handler.started.await(5, TimeUnit.SECONDS) shouldBe true
        }
        handler.cancelled.await(5, TimeUnit.SECONDS) shouldBe true
        val stopped = CountDownLatch(1)
        poller.stop { stopped.countDown() }
        stopped.await(5, TimeUnit.SECONDS) shouldBe true
        status.failure shouldBe null
    }

    @ParameterizedTest
    @ValueSource(strings = ["idle-backoff", "error-backoff"])
    fun `an initial interval above the maximum identifies the invalid backoff`(policy: String) {
        val error =
            shouldThrow<BeansException> {
                context(
                    "adaptive-poller.$policy.type=exponential",
                    "adaptive-poller.$policy.initial-interval=30s",
                ) { register(IdleHandler::class.java) }
            }
        val message = error.mostSpecificCause.message!!
        message shouldContain "adaptive-poller.$policy.max-interval (10000ms)"
        message shouldContain "adaptive-poller.$policy.initial-interval (30000ms)"
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `ambiguous handlers fail startup even with a primary candidate`(primary: Boolean) {
        val error =
            shouldThrow<BeansException> {
                context {
                    registerBean("firstHandler", IdleHandler::class.java, Supplier { IdleHandler() })
                    registerBean("secondHandler", IdleHandler::class.java, Supplier { IdleHandler() })
                    getBeanDefinition("firstHandler").isPrimary = primary
                }
            }
        error.mostSpecificCause.message!! shouldContain "exactly one"
    }
}
