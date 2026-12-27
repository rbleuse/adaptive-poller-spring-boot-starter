package io.github.rbleuse.poller

import io.github.rbleuse.poller.configuration.AdaptivePollerProperties
import io.github.rbleuse.poller.handler.PollingHandler
import io.github.rbleuse.poller.trigger.PollingTrigger
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldContain
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import org.slf4j.MDC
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
import org.springframework.core.task.SimpleAsyncTaskExecutor
import org.springframework.core.task.TaskDecorator
import org.springframework.scheduling.annotation.Async
import org.springframework.scheduling.annotation.EnableAsync
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor
import org.springframework.util.backoff.BackOff
import org.springframework.util.backoff.BackOffExecution
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.function.Supplier

class AdaptivePollerAutoConfigurationTest {
    @EnableAsync
    class AsyncConfiguration

    open class AsyncService {
        @Async
        open fun thread(): CompletableFuture<Thread> = CompletableFuture.completedFuture(Thread.currentThread())
    }

    private fun isVirtual(thread: Thread) =
        Runtime.version().feature() >= 21 && Thread::class.java.getMethod("isVirtual").invoke(thread) == true

    @ParameterizedTest
    @CsvSource("false,false", "false,true", "true,false", "true,true")
    fun `Boot threading, application async and decorators coexist during shutdown in claim`(
        virtual: Boolean,
        propagate: Boolean,
    ) {
        val expectedVirtual = virtual && Runtime.version().feature() >= 21
        val claim = CompletableFuture<Thread>()
        val release = CountDownLatch(1)
        val workerThreads = LinkedBlockingQueue<Thread>()
        val restored = LinkedBlockingQueue<String>()
        val processed = CountDownLatch(2)
        val acknowledgements = LinkedBlockingQueue<String>()
        val decorator =
            TaskDecorator { task ->
                Runnable {
                    MDC.put("batch", "outer")
                    try {
                        task.run()
                        restored.add(MDC.get("batch") ?: "missing")
                    } finally {
                        MDC.clear()
                    }
                }
            }
        val handler =
            object : PollingHandler<Int> {
                override fun claim(limit: Int): List<Int> {
                    claim.complete(Thread.currentThread())
                    MDC.put("batch", "claimed")
                    check(release.await(10, TimeUnit.SECONDS))
                    return listOf(1, 2)
                }

                override fun process(item: Int) {
                    workerThreads.add(Thread.currentThread())
                    processed.countDown()
                    check(processed.await(5, TimeUnit.SECONDS))
                }

                override fun onProcessSuccess(item: Int) {
                    acknowledgements.add(MDC.get("batch"))
                }
            }
        context(
            "adaptive-poller.max-concurrency=2",
            "spring.threads.virtual.enabled=$virtual",
            "spring.task.execution.propagate-context=$propagate",
            "spring.task.execution.simple.concurrency-limit=1",
            "spring.task.execution.pool.core-size=1",
            "spring.task.execution.pool.max-size=1",
        ) {
            register(AsyncConfiguration::class.java, AsyncService::class.java)
            registerBean("handler", PollingHandler::class.java, Supplier { handler })
            registerBean("customDecorator", TaskDecorator::class.java, Supplier { decorator })
        }.use { ctx ->
            // Spring stops the poller before this dependency in the same phase.
            ctx.beanFactory.registerSingleton(
                "releaseClaim",
                object : SmartLifecycle {
                    override fun start() = Unit

                    override fun isRunning() = true

                    override fun stop() = release.countDown()
                },
            )
            ctx.beanFactory.registerDependentBean("releaseClaim", "adaptivePoller")
            for (name in listOf("applicationTaskExecutor", "adaptivePollerCoordinatorExecutor", "adaptivePollerWorkerExecutor")) {
                val bean = ctx.getBean(name)
                (bean is SimpleAsyncTaskExecutor) shouldBe expectedVirtual
                (bean is ThreadPoolTaskExecutor) shouldBe !expectedVirtual
            }
            val application = ctx.getBean(AsyncService::class.java).thread().get(5, TimeUnit.SECONDS)
            application.name.startsWith("task-") shouldBe true
            isVirtual(application) shouldBe expectedVirtual
            isVirtual(claim.get(5, TimeUnit.SECONDS)) shouldBe expectedVirtual
        }
        workerThreads.size shouldBe 2
        workerThreads.all { isVirtual(it) == expectedVirtual } shouldBe true
        acknowledgements.toList() shouldBe List(2) { "claimed" }
        List(4) { restored.poll(5, TimeUnit.SECONDS) } shouldBe List(4) { "outer" }
    }

    @Test
    fun `both dedicated executors can be replaced by name`() {
        val calls = LinkedBlockingQueue<String>()
        val first = AtomicBoolean(true)
        val handler =
            object : PollingHandler<Int> {
                override fun claim(limit: Int): List<Int> {
                    if (!first.getAndSet(false)) return emptyList()
                    calls.add(Thread.currentThread().name.substringBefore(" @coroutine"))
                    return listOf(1)
                }

                override fun process(item: Int) {
                    calls.add(Thread.currentThread().name.substringBefore(" @coroutine"))
                }
            }
        context {
            registerBean("handler", PollingHandler::class.java, Supplier { handler })
            for (name in listOf("Coordinator", "Worker")) {
                registerBean(
                    "adaptivePoller${name}Executor",
                    java.util.concurrent.ExecutorService::class.java,
                    Supplier { Executors.newSingleThreadExecutor { task -> Thread(task, name) } },
                )
            }
        }.use { ctx ->
            calls.poll(5, TimeUnit.SECONDS) shouldBe "Coordinator"
            calls.poll(5, TimeUnit.SECONDS) shouldBe "Worker"
            ctx.getBean(AdaptivePoller::class.java).stop()
        }
    }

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
        override fun claim(limit: Int): List<Int> = emptyList()

        override fun process(item: Int) = Unit
    }

    class TriggerService(
        val trigger: PollingTrigger,
    )

    class IndirectTriggerHandler(
        val service: TriggerService,
    ) : PollingHandler<Int> by IdleHandler()

    @Test
    fun `a handler can inject a service that needs the trigger`() {
        context { register(IndirectTriggerHandler::class.java, TriggerService::class.java) }.use { ctx ->
            ctx.getBean(IndirectTriggerHandler::class.java).service.trigger shouldBe ctx.getBean(PollingTrigger::class.java)
        }
    }

    class ManagedHandler(
        val trigger: PollingTrigger,
    ) : PollingHandler<Int>,
        SmartLifecycle,
        DisposableBean {
        val processing = CountDownLatch(1)
        val release = CountDownLatch(1)
        val events = LinkedBlockingQueue<String>()
        private var running = false
        private val interrupted = CountDownLatch(1)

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
            events.add(if (release.count > 0 && interrupted.await(5, TimeUnit.SECONDS)) "cancelled" else "destroy")
        }

        override fun claim(limit: Int): List<Int> {
            events.add("claim")
            return listOf(1)
        }

        override fun process(item: Int) {
            processing.countDown()
            try {
                release.await()
            } catch (failure: InterruptedException) {
                interrupted.countDown()
                throw failure
            }
        }

        override fun onProcessSuccess(item: Int) {
            events.add("ack")
        }
    }

    @Test
    fun `a lifecycle handler can inject the trigger and stays open through acknowledgment`() {
        val ctx =
            context("adaptive-poller.max-concurrency=1") {
                register(ManagedHandler::class.java)
            }
        val handler = ctx.getBean(ManagedHandler::class.java)
        ctx.use {
            handler.trigger shouldBe ctx.getBean(PollingTrigger::class.java)
            handler.processing.await(5, TimeUnit.SECONDS) shouldBe true
            // Release the worker in the poller's phase, before Spring stops the handler in phase zero.
            ctx.beanFactory.registerSingleton(
                "releaseWorker",
                object : SmartLifecycle {
                    override fun start() = Unit

                    override fun isRunning() = true

                    override fun stop() {
                        handler.release.countDown()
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
                        override fun claim(limit: Int): List<Int> {
                            claims.add(this)
                            return emptyList()
                        }

                        override fun process(item: Int) = Unit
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

        override fun claim(limit: Int): List<Int> {
            val batch = listOfNotNull(items.poll())
            firstClaim.countDown()
            return batch
        }

        override fun process(item: Int) {
            processed.add(item * 2)
        }

        override fun onProcessSuccess(item: Int) {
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
                override fun claim(limit: Int): List<Int> {
                    check(!claimFails) { "claim failed" }
                    return emptyList()
                }

                override fun process(item: Int) = Unit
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
        context().use {
            it.getBeansOfType(PollingTrigger::class.java).isEmpty() shouldBe true
            it.containsBean("adaptivePollerCoordinatorExecutor") shouldBe false
            it.containsBean("adaptivePollerWorkerExecutor") shouldBe false
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["false", "yes"])
    fun `false and unsupported values leave the dispatcher disabled`(enabled: String) {
        context("adaptive-poller.enabled=$enabled") {
            register(IdleHandler::class.java, WorkNotifications::class.java)
        }.use {
            it.getBean(WorkNotifications::class.java).trigger shouldBe null
            it.containsBean("adaptivePollerCoordinatorExecutor") shouldBe false
            it.containsBean("adaptivePollerWorkerExecutor") shouldBe false
        }
    }

    @Test
    fun `true enables the dispatcher`() {
        context("adaptive-poller.enabled=true") {
            register(IdleHandler::class.java)
        }.use {
            it.getBeansOfType(PollingTrigger::class.java).size shouldBe 1
            it.getBean(PollerControl::class.java).current?.failure shouldBe null
        }
    }

    @Test
    fun `the previous auto-configuration name still works in exclusions`() {
        context("spring.autoconfigure.exclude=io.github.rbleuse.poller.AdaptivePollerAutoConfiguration") {
            register(IdleHandler::class.java)
        }.use { it.getBeansOfType(PollingTrigger::class.java).isEmpty() shouldBe true }
    }

    @Test
    fun `component scanning does not load executors or metrics when the poller is disabled`() {
        AnnotationConfigApplicationContext().use { ctx ->
            TestPropertyValues.of("adaptive-poller.enabled=false").applyTo(ctx)
            ctx.register(ScanningApplication::class.java, IdleHandler::class.java, SimpleMeterRegistry::class.java)
            ctx.refresh()

            ctx.getBeansOfType(PollingTrigger::class.java).isEmpty() shouldBe true
            ctx.containsBean("adaptivePollerCoordinatorExecutor") shouldBe false
            ctx.containsBean("adaptivePollerWorkerExecutor") shouldBe false
            ctx.containsBean("adaptivePollerMetrics") shouldBe false
        }
    }

    @Test
    fun `invalid backoff settings fail startup`() {
        val error =
            shouldThrow<BeansException> {
                context("adaptive-poller.error-backoff.initial-interval=30s") { register(IdleHandler::class.java) }
            }
        error.mostSpecificCause.message!! shouldContain "adaptive-poller.error-backoff.initial-interval"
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
