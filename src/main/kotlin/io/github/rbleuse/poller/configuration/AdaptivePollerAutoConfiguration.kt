package io.github.rbleuse.poller.configuration

import io.github.rbleuse.poller.AdaptivePoller
import io.github.rbleuse.poller.Poller
import io.github.rbleuse.poller.PollerControl
import io.github.rbleuse.poller.PollerLivenessListener
import io.github.rbleuse.poller.handler.PollingHandler
import io.micrometer.core.instrument.MeterRegistry
import org.springframework.beans.factory.ObjectProvider
import org.springframework.beans.factory.SmartInitializingSingleton
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory
import org.springframework.beans.factory.support.AbstractBeanDefinition
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.autoconfigure.condition.SearchStrategy
import org.springframework.boot.autoconfigure.task.TaskExecutionAutoConfiguration
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.ApplicationContext
import org.springframework.context.ApplicationEventPublisher
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Import
import org.springframework.util.backoff.BackOff
import java.util.concurrent.Executor

/** Configures one poller for the single local [PollingHandler] when polling is enabled. */
@AutoConfiguration(after = [TaskExecutionAutoConfiguration::class])
@ConditionalOnBooleanProperty(
    prefix = AdaptivePollerProperties.PREFIX,
    name = ["enabled"],
    matchIfMissing = true,
)
@ConditionalOnBean(PollingHandler::class, search = SearchStrategy.CURRENT)
@EnableConfigurationProperties(AdaptivePollerProperties::class)
@Import(AdaptivePollerExecutorConfiguration::class, AdaptivePollerAutoConfiguration.MetricsConfiguration::class)
class AdaptivePollerAutoConfiguration {
    companion object {
        private const val IDLE_BACKOFF_BEAN_NAME = "adaptivePollerIdleBackOff"
        private const val ERROR_BACKOFF_BEAN_NAME = "adaptivePollerErrorBackOff"
        private const val ADAPTIVE_POLLER_BEAN_NAME = "adaptivePoller"
    }

    /** Default backoff for empty claims. */
    @Bean(defaultCandidate = false)
    @ConditionalOnMissingBean(name = [IDLE_BACKOFF_BEAN_NAME], search = SearchStrategy.CURRENT)
    fun adaptivePollerIdleBackOff(properties: AdaptivePollerProperties): BackOff = properties.createIdleBackoff()

    /** Default backoff for failed claims. */
    @Bean(defaultCandidate = false)
    @ConditionalOnMissingBean(name = [ERROR_BACKOFF_BEAN_NAME], search = SearchStrategy.CURRENT)
    fun adaptivePollerErrorBackOff(properties: AdaptivePollerProperties): BackOff = properties.createErrorBackoff()

    @Bean
    internal fun adaptivePollerControl() = PollerControl()

    @Bean
    internal fun adaptivePollerEngine(
        beanFactory: ConfigurableListableBeanFactory,
        properties: AdaptivePollerProperties,
        @Qualifier(IDLE_BACKOFF_BEAN_NAME) idleBackoff: BackOff,
        @Qualifier(ERROR_BACKOFF_BEAN_NAME) errorBackoff: BackOff,
        @Qualifier(COORDINATOR_EXECUTOR_BEAN_NAME) coordinator: Executor,
        @Qualifier(WORKER_EXECUTOR_BEAN_NAME) workers: Executor,
        publisher: ApplicationEventPublisher,
    ) = Poller(
        resolveHandler = localHandlerProvider(beanFactory),
        properties = properties,
        idleBackoff = idleBackoff,
        errorBackoff = errorBackoff,
        coordinator = coordinator,
        workers = workers,
        publisher = publisher,
    )

    @Bean(ADAPTIVE_POLLER_BEAN_NAME)
    internal fun adaptivePoller(
        poller: Poller,
        control: PollerControl,
    ) = AdaptivePoller(poller, control)

    @Bean
    @ConditionalOnBooleanProperty(
        prefix = AdaptivePollerProperties.PREFIX,
        name = ["liveness.enabled"],
        matchIfMissing = true,
    )
    internal fun adaptivePollerLivenessListener(
        context: ApplicationContext,
        control: PollerControl,
    ) = PollerLivenessListener(context, control)

    /** Select one local candidate without instantiating a lazy parent or caching a prototype. */
    private fun localHandlerProvider(beanFactory: ConfigurableListableBeanFactory): () -> PollingHandler<*> {
        val names =
            beanFactory.getBeanNamesForType(PollingHandler::class.java).filter { name ->
                if (!beanFactory.containsBeanDefinition(name)) return@filter true
                val definition = beanFactory.getMergedBeanDefinition(name)
                definition.isAutowireCandidate && (definition !is AbstractBeanDefinition || definition.isDefaultCandidate)
            }
        require(names.size == 1) { "Declare exactly one PollingHandler, found ${names.size}" }
        val name = names.single()
        beanFactory.registerDependentBean(name, ADAPTIVE_POLLER_BEAN_NAME)
        return { beanFactory.getBean(name, PollingHandler::class.java) }
    }

    @ConditionalOnClass(MeterRegistry::class)
    class MetricsConfiguration {
        /** Register the in-flight gauge once Spring can select a unique registry. */
        @Bean("adaptivePollerMetrics")
        internal fun adaptivePollerMetrics(
            poller: AdaptivePoller,
            registries: ObjectProvider<MeterRegistry>,
        ) = SmartInitializingSingleton {
            registries.ifUnique?.gauge("adaptive.poller.in.flight", poller) { it.inFlight.toDouble() }
        }
    }
}
