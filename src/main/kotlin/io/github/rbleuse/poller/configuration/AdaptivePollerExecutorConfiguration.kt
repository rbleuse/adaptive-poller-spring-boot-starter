package io.github.rbleuse.poller.configuration

import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnThreading
import org.springframework.boot.autoconfigure.condition.SearchStrategy
import org.springframework.boot.task.SimpleAsyncTaskExecutorBuilder
import org.springframework.boot.task.ThreadPoolTaskExecutorBuilder
import org.springframework.boot.thread.Threading
import org.springframework.context.annotation.Bean
import org.springframework.core.task.SimpleAsyncTaskExecutor
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor

internal const val COORDINATOR_EXECUTOR_BEAN_NAME = "adaptivePollerCoordinatorExecutor"
internal const val WORKER_EXECUTOR_BEAN_NAME = "adaptivePollerWorkerExecutor"

// Import only through the starter so component scanning respects the poller's conditions.
internal class AdaptivePollerExecutorConfiguration {
    @Bean(COORDINATOR_EXECUTOR_BEAN_NAME, defaultCandidate = false)
    @ConditionalOnMissingBean(name = [COORDINATOR_EXECUTOR_BEAN_NAME], search = SearchStrategy.CURRENT)
    @ConditionalOnThreading(Threading.PLATFORM)
    internal fun platformCoordinator(builder: ObjectProvider<ThreadPoolTaskExecutorBuilder>) =
        pool(builder, 1, "adaptive-poller-coordinator-")

    @Bean(WORKER_EXECUTOR_BEAN_NAME, defaultCandidate = false)
    @ConditionalOnMissingBean(name = [WORKER_EXECUTOR_BEAN_NAME], search = SearchStrategy.CURRENT)
    @ConditionalOnThreading(Threading.PLATFORM)
    internal fun platformWorkers(
        builder: ObjectProvider<ThreadPoolTaskExecutorBuilder>,
        properties: AdaptivePollerProperties,
    ) = pool(builder, properties.maxConcurrency, "adaptive-poller-worker-")

    private fun pool(
        builder: ObjectProvider<ThreadPoolTaskExecutorBuilder>,
        size: Int,
        prefix: String,
    ): ThreadPoolTaskExecutor =
        builder
            .getIfAvailable { ThreadPoolTaskExecutorBuilder() }
            .corePoolSize(size)
            .maxPoolSize(size)
            .queueCapacity(size)
            .acceptTasksAfterContextClose(true)
            .threadNamePrefix(prefix)
            .build()

    @Bean(COORDINATOR_EXECUTOR_BEAN_NAME, defaultCandidate = false)
    @ConditionalOnMissingBean(name = [COORDINATOR_EXECUTOR_BEAN_NAME], search = SearchStrategy.CURRENT)
    @ConditionalOnThreading(Threading.VIRTUAL)
    internal fun virtualCoordinator(builder: ObjectProvider<SimpleAsyncTaskExecutorBuilder>) =
        virtual(builder, "adaptive-poller-coordinator-")

    @Bean(WORKER_EXECUTOR_BEAN_NAME, defaultCandidate = false)
    @ConditionalOnMissingBean(name = [WORKER_EXECUTOR_BEAN_NAME], search = SearchStrategy.CURRENT)
    @ConditionalOnThreading(Threading.VIRTUAL)
    internal fun virtualWorkers(builder: ObjectProvider<SimpleAsyncTaskExecutorBuilder>) = virtual(builder, "adaptive-poller-worker-")

    private fun virtual(
        builder: ObjectProvider<SimpleAsyncTaskExecutorBuilder>,
        prefix: String,
    ): SimpleAsyncTaskExecutor =
        builder
            .getIfAvailable { SimpleAsyncTaskExecutorBuilder() }
            .virtualThreads(true)
            .concurrencyLimit(SimpleAsyncTaskExecutor.UNBOUNDED_CONCURRENCY)
            .threadNamePrefix(prefix)
            .build()
}
