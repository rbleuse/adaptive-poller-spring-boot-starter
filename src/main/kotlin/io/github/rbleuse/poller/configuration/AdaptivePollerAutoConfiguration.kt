package io.github.rbleuse.poller.configuration

import io.github.rbleuse.poller.AdaptivePoller
import io.github.rbleuse.poller.PollerControl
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
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Import
import org.springframework.util.backoff.BackOff

/**
 * Configures an [AdaptivePoller] when the starter is enabled and a handler bean is present.
 *
 * The context must provide exactly one [PollingHandler].
 */
@AutoConfiguration
@ConditionalOnBooleanProperty(
    prefix = AdaptivePollerProperties.PREFIX,
    name = ["enabled"],
    matchIfMissing = true,
)
@ConditionalOnBean(PollingHandler::class, search = SearchStrategy.CURRENT)
@EnableConfigurationProperties(AdaptivePollerProperties::class)
@Import(AdaptivePollerAutoConfiguration.MetricsConfiguration::class)
class AdaptivePollerAutoConfiguration {
    companion object {
        private const val IDLE_BACKOFF_BEAN_NAME = "adaptivePollerIdleBackOff"
        private const val ERROR_BACKOFF_BEAN_NAME = "adaptivePollerErrorBackOff"
        private const val ADAPTIVE_POLLER_BEAN_NAME = "adaptivePoller"
    }

    /**
     * Supplies the default policy for empty claims. A bean named `adaptivePollerIdleBackOff`
     * overrides this default.
     *
     * @param properties settings that supply the idle delay policy
     * @return the configured idle backoff
     */
    @Bean(defaultCandidate = false)
    @ConditionalOnMissingBean(name = [IDLE_BACKOFF_BEAN_NAME], search = SearchStrategy.CURRENT)
    fun adaptivePollerIdleBackOff(properties: AdaptivePollerProperties): BackOff = properties.createIdleBackoff()

    /**
     * Supplies the default policy for failed claims. A bean named `adaptivePollerErrorBackOff`
     * overrides this default.
     *
     * @param properties settings that supply the delay policy for failed claims
     * @return the configured error backoff
     */
    @Bean(defaultCandidate = false)
    @ConditionalOnMissingBean(name = [ERROR_BACKOFF_BEAN_NAME], search = SearchStrategy.CURRENT)
    fun adaptivePollerErrorBackOff(properties: AdaptivePollerProperties): BackOff = properties.createErrorBackoff()

    @Bean
    internal fun adaptivePollerControl() = PollerControl()

    @Bean(ADAPTIVE_POLLER_BEAN_NAME)
    internal fun adaptivePoller(
        beanFactory: ConfigurableListableBeanFactory,
        control: PollerControl,
        properties: AdaptivePollerProperties,
        @Qualifier(IDLE_BACKOFF_BEAN_NAME) idleBackoff: BackOff,
        @Qualifier(ERROR_BACKOFF_BEAN_NAME) errorBackoff: BackOff,
    ): AdaptivePoller =
        AdaptivePoller(
            resolveHandler = localHandlerProvider(beanFactory),
            control = control,
            properties = properties,
            idleBackoff = idleBackoff,
            errorBackoff = errorBackoff,
        )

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

    /** Configures the poller's metrics when Micrometer is on the classpath. */
    @ConditionalOnClass(MeterRegistry::class)
    class MetricsConfiguration {
        /**
         * Registers the `adaptive.poller.in.flight` gauge when Spring can select a single registry.
         *
         * @param poller source of the occupied slot count
         * @param registries provider used to look up the registry
         * @return the initializer that registers the gauge after singleton beans are instantiated
         */
        @Bean("adaptivePollerMetrics")
        internal fun adaptivePollerMetrics(
            poller: AdaptivePoller,
            registries: ObjectProvider<MeterRegistry>,
        ) = SmartInitializingSingleton {
            registries.ifUnique?.gauge("adaptive.poller.in.flight", poller) { it.inFlight.toDouble() }
        }
    }
}
