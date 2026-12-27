package io.github.rbleuse.poller

import io.github.rbleuse.poller.configuration.AdaptivePollerAutoConfiguration
import io.github.rbleuse.poller.configuration.AdaptivePollerProperties
import io.github.rbleuse.poller.handler.PollingHandler
import io.github.rbleuse.poller.trigger.PollingTrigger
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldContain
import io.kotest.matchers.string.shouldStartWith
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import org.slf4j.MDC
import org.springframework.beans.BeansException
import org.springframework.beans.factory.DisposableBean
import org.springframework.beans.factory.getBean
import org.springframework.beans.factory.support.BeanDefinitionOverrideException
import org.springframework.boot.autoconfigure.ImportAutoConfiguration
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.autoconfigure.context.LifecycleAutoConfiguration
import org.springframework.boot.autoconfigure.task.TaskExecutionAutoConfiguration
import org.springframework.boot.test.context.FilteredClassLoader
import org.springframework.boot.test.util.TestPropertyValues
import org.springframework.context.ConfigurableApplicationContext
import org.springframework.context.SmartLifecycle
import org.springframework.context.annotation.AnnotationConfigApplicationContext
import org.springframework.context.support.registerBean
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
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit

class AdaptivePollerAutoConfigurationTest {
    @ImportAutoConfiguration(AdaptivePollerAutoConfiguration::class)
    class PollerConfiguration

    private fun context(
        vararg properties: String,
        configuration: Class<*> = PollerConfiguration::class.java,
        setup: AnnotationConfigApplicationContext.() -> Unit = {},
    ) = AnnotationConfigApplicationContext().apply {
        TestPropertyValues
            .of(
                "adaptive-poller.poll-interval=1m",
                "adaptive-poller.idle-backoff.type=fixed",
                "adaptive-poller.idle-backoff.initial-interval=1m",
                *properties,
            ).applyTo(this)
        register(configuration)
        setup()
        refresh()
    }

    // Spring calls this dependency after requesting poller shutdown, before it waits for the phase.
    private fun ConfigurableApplicationContext.releaseOnStop(latch: CountDownLatch) {
        beanFactory.registerSingleton(
            "releaseWork",
            object : SmartLifecycle {
                override fun start() = Unit

                override fun isRunning() = true

                override fun stop() = latch.countDown()
            },
        )
        beanFactory.registerDependentBean("releaseWork", "adaptivePoller")
    }

    @EnableAsync
    @ImportAutoConfiguration(TaskExecutionAutoConfiguration::class)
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
        val work =
            handler(
                claim = {
                    claim.complete(Thread.currentThread())
                    MDC.put("batch", "claimed")
                    check(release.await(10, TimeUnit.SECONDS))
                    listOf(1, 2)
                },
                onSuccess = { acknowledgements.add(MDC.get("batch")) },
            ) {
                workerThreads.add(Thread.currentThread())
                processed.countDown()
                check(processed.await(5, TimeUnit.SECONDS))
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
            registerBean<PollingHandler<Int>> { work }
            registerBean<TaskDecorator> { decorator }
        }.use { ctx ->
            ctx.releaseOnStop(release)
            val type = if (expectedVirtual) SimpleAsyncTaskExecutor::class.java else ThreadPoolTaskExecutor::class.java
            for (name in listOf("applicationTaskExecutor", "adaptivePollerCoordinatorExecutor", "adaptivePollerWorkerExecutor")) {
                type.isInstance(ctx.getBean(name)) shouldBe true
            }
            val application = ctx.getBean<AsyncService>().thread().get(5, TimeUnit.SECONDS)
            application.name shouldStartWith "task-"
            isVirtual(application) shouldBe expectedVirtual
            isVirtual(claim.get(5, TimeUnit.SECONDS)) shouldBe expectedVirtual
        }
        workerThreads.size shouldBe 2
        workerThreads.all { isVirtual(it) == expectedVirtual } shouldBe true
        acknowledgements.toList() shouldBe List(2) { "claimed" }
        List(4) { restored.poll(5, TimeUnit.SECONDS) } shouldBe List(4) { "outer" }
    }

    @ParameterizedTest
    @CsvSource(
        "adaptivePollerCoordinatorExecutor,false",
        "adaptivePollerCoordinatorExecutor,true",
        "adaptivePollerWorkerExecutor,false",
        "adaptivePollerWorkerExecutor,true",
    )
    fun `poller executor names are reserved with Boot defaults`(
        name: String,
        virtual: Boolean,
    ) {
        val conflict =
            shouldThrow<BeanDefinitionOverrideException> {
                context("spring.threads.virtual.enabled=$virtual") {
                    setAllowBeanDefinitionOverriding(false)
                    register(IdleHandler::class.java)
                    registerBean(name) { SimpleAsyncTaskExecutor("custom-") }
                }.close()
            }
        conflict.beanName shouldBe name
    }

    @SpringBootApplication(scanBasePackageClasses = [AdaptivePoller::class], proxyBeanMethods = false)
    class ScanningApplication

    class WorkNotifications(
        val trigger: PollingTrigger?,
    )

    class IdleHandler : PollingHandler<Int> by handler()

    class TriggerService(
        val trigger: PollingTrigger,
    )

    class IndirectTriggerHandler(
        val service: TriggerService,
    ) : PollingHandler<Int> by IdleHandler()

    @Test
    fun `a handler can inject a service that needs the trigger`() {
        context { register(IndirectTriggerHandler::class.java, TriggerService::class.java) }.use { ctx ->
            ctx.getBean<IndirectTriggerHandler>().service.trigger shouldBe ctx.getBean<PollingTrigger>()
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

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `Spring drains the worker or requests cancellation before destroying the handler`(timeout: Boolean) {
        val gracePeriod = if (timeout) "0s" else "5s"
        val handler =
            context("adaptive-poller.max-concurrency=1", "spring.lifecycle.timeout-per-shutdown-phase=$gracePeriod") {
                register(LifecycleAutoConfiguration::class.java, ManagedHandler::class.java)
            }.use { ctx ->
                val work = ctx.getBean<ManagedHandler>()
                work.trigger shouldBe ctx.getBean<PollingTrigger>()
                work.processing.await(5, TimeUnit.SECONDS) shouldBe true
                if (!timeout) ctx.releaseOnStop(work.release)
                work
            }
        if (timeout) {
            handler.events.last() shouldBe "cancelled"
        } else {
            handler.events.toList() shouldBe listOf("start", "claim", "ack", "stop", "destroy")
        }
    }

    @Test
    fun `restarting polling resolves a fresh prototype handler`() {
        val claims = LinkedBlockingQueue<PollingHandler<Int>>()

        class PrototypeHandler : PollingHandler<Int> by IdleHandler() {
            override fun claim(limit: Int): List<Int> {
                claims.add(this)
                return emptyList()
            }
        }
        context {
            registerBean<PrototypeHandler>("handler", { it.scope = "prototype" }) { PrototypeHandler() }
        }.use { ctx ->
            val poller = ctx.getBean<AdaptivePoller>()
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
                child.getBean<PollingTrigger>() shouldBe root.getBean<PollingTrigger>()
            }
            context {
                parent = root
                register(KotlinConsumer::class.java, SimpleMeterRegistry::class.java)
            }.use { child ->
                child.getBean<KotlinConsumer>().firstClaim.await(5, TimeUnit.SECONDS) shouldBe true
                child.containsLocalBean("adaptivePollerIdleBackOff") shouldBe true
                child.containsLocalBean("adaptivePollerErrorBackOff") shouldBe true
            }
        }
    }

    @Test
    fun `resolving a local handler leaves lazy parent handlers untouched`() {
        AnnotationConfigApplicationContext().use { root ->
            root.registerBean<IdleHandler>("parentHandler", { it.isLazyInit = true })
            root.refresh()
            context {
                parent = root
                register(IdleHandler::class.java)
            }.use { child ->
                child.getBean<AdaptivePoller>().isRunning shouldBe true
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
        context("adaptive-poller.enabled=true", "adaptive-poller.min-wake-interval=25ms") {
            register(KotlinConsumer::class.java, SimpleMeterRegistry::class.java, WorkNotifications::class.java)
        }.use { ctx ->
            ctx.getBeansOfType(PollingTrigger::class.java).size shouldBe 1
            ctx.getBean<AdaptivePollerProperties>().minWakeInterval shouldBe Duration.ofMillis(25)
            val handler = ctx.getBean<KotlinConsumer>()
            handler.firstClaim.await(5, TimeUnit.SECONDS) shouldBe true
            handler.items.add(42)
            checkNotNull(ctx.getBean<WorkNotifications>().trigger).trigger()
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

        val work =
            handler(claim = {
                check(!claimFails) { "claim failed" }
                emptyList()
            })
        FilteredClassLoader("io.micrometer.core").use { loader ->
            context {
                classLoader = loader
                registerBean<PollingHandler<Int>> { work }
                registerBean<BackOff>("adaptivePollerIdleBackOff") { observedPolicy("idle") }
                registerBean<BackOff>("adaptivePollerErrorBackOff") { observedPolicy("error") }
            }.use { ctx ->
                ctx.containsBean("adaptivePollerMetrics") shouldBe false
                appliedPolicies.poll(5, TimeUnit.SECONDS) shouldBe if (claimFails) "error" else "idle"
            }
        }
    }

    private fun assertDisabled(ctx: ConfigurableApplicationContext) {
        ctx.getBeansOfType(PollingTrigger::class.java).isEmpty() shouldBe true
        ctx.getBeansOfType(Poller::class.java).isEmpty() shouldBe true
        ctx.getBeansOfType(PollerLivenessListener::class.java).isEmpty() shouldBe true
        ctx.containsBean("adaptivePoller") shouldBe false
        ctx.containsBean("adaptivePollerCoordinatorExecutor") shouldBe false
        ctx.containsBean("adaptivePollerWorkerExecutor") shouldBe false
        ctx.containsBean("adaptivePollerMetrics") shouldBe false
    }

    @Test
    fun `no handler means no poller`() {
        context().use(::assertDisabled)
    }

    @ParameterizedTest
    @ValueSource(strings = ["false", "yes"])
    fun `false and unsupported values leave the poller disabled`(enabled: String) {
        context("adaptive-poller.enabled=$enabled") {
            register(IdleHandler::class.java, WorkNotifications::class.java)
        }.use { ctx ->
            assertDisabled(ctx)
            ctx.getBean<WorkNotifications>().trigger shouldBe null
        }
    }

    @Test
    fun `the previous auto-configuration name still works in exclusions`() {
        context(
            "spring.autoconfigure.exclude=io.github.rbleuse.poller.AdaptivePollerAutoConfiguration",
            configuration = PollerTestApplication::class.java,
        ) { register(IdleHandler::class.java) }.use(::assertDisabled)
    }

    @Test
    fun `component scanning respects the disabled starter`() {
        context("adaptive-poller.enabled=false", configuration = ScanningApplication::class.java) {
            register(IdleHandler::class.java, SimpleMeterRegistry::class.java)
        }.use(::assertDisabled)
    }

    @Test
    fun `invalid backoff settings fail startup`() {
        val error =
            shouldThrow<BeansException> {
                context("adaptive-poller.error-backoff.initial-interval=30s") { register(IdleHandler::class.java) }.close()
            }
        error.mostSpecificCause.message!! shouldContain "adaptive-poller.error-backoff.initial-interval"
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `ambiguous handlers fail startup even with a primary candidate`(primary: Boolean) {
        val error =
            shouldThrow<BeansException> {
                context {
                    registerBean<IdleHandler>("firstHandler", { it.isPrimary = primary })
                    registerBean<IdleHandler>("secondHandler")
                }.close()
            }
        error.mostSpecificCause.message!! shouldContain "exactly one"
    }
}
