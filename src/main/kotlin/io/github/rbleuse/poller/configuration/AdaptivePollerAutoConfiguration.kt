package io.github.rbleuse.poller.configuration

import io.github.rbleuse.poller.AdaptivePoller
import io.github.rbleuse.poller.handler.PollingHandler
import io.micrometer.core.instrument.MeterRegistry
import org.springframework.beans.factory.ObjectProvider
import org.springframework.beans.factory.SmartInitializingSingleton
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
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
@ConditionalOnBean(PollingHandler::class)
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
    @ConditionalOnMissingBean(name = [IDLE_BACKOFF_BEAN_NAME])
    fun adaptivePollerIdleBackOff(properties: AdaptivePollerProperties): BackOff = properties.idleBackoff.create()

    /**
     * Supplies the default policy for failed claims. A bean named `adaptivePollerErrorBackOff`
     * overrides this default.
     *
     * @param properties settings that supply the delay policy for failed claims
     * @return the configured error backoff
     */
    @Bean(defaultCandidate = false)
    @ConditionalOnMissingBean(name = [ERROR_BACKOFF_BEAN_NAME])
    fun adaptivePollerErrorBackOff(properties: AdaptivePollerProperties): BackOff = properties.errorBackoff.create()

    /**
     * Creates the poller from the single handler supplied by the application context.
     *
     * @param handlers provider of Kotlin suspending handlers
     * @param properties settings for polling and processing
     * @param idleBackoff delay policy after empty claims
     * @param errorBackoff delay policy after failed claims
     * @return the lifecycle-managed poller
     * @throws IllegalArgumentException if the provider supplies anything other than one handler
     */
    @Bean(ADAPTIVE_POLLER_BEAN_NAME)
    internal fun adaptivePoller(
        handlers: ObjectProvider<PollingHandler<*>>,
        properties: AdaptivePollerProperties,
        @Qualifier(IDLE_BACKOFF_BEAN_NAME) idleBackoff: BackOff,
        @Qualifier(ERROR_BACKOFF_BEAN_NAME) errorBackoff: BackOff,
    ): AdaptivePoller {
        val candidates = handlers.toList()
        require(candidates.size == 1) {
            "Declare exactly one PollingHandler, found ${candidates.size}"
        }
        return AdaptivePoller(candidates.single(), properties, idleBackoff, errorBackoff)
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
