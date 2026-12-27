package io.github.rbleuse.poller

import io.github.rbleuse.poller.handler.PollingHandler
import kotlinx.coroutines.Job
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.springframework.boot.autoconfigure.EnableAutoConfiguration
import kotlin.time.Duration.Companion.seconds

@EnableAutoConfiguration
internal class PollerTestApplication

internal fun Job.awaitCompletion() = runBlocking { withTimeout(5.seconds) { join() } }

internal fun handler(
    claim: (Int) -> List<Int> = { emptyList() },
    onSuccess: ((Int) -> Unit)? = null,
    onFailure: ((Int, Throwable) -> Unit)? = null,
    process: (Int) -> Unit = {},
) = object : PollingHandler<Int> {
    override fun claim(limit: Int) = claim(limit)

    override fun process(item: Int) = process(item)

    override fun onProcessSuccess(item: Int) = onSuccess?.invoke(item) ?: super.onProcessSuccess(item)

    override fun onProcessFailure(
        item: Int,
        cause: Throwable,
    ) = onFailure?.invoke(item, cause) ?: super.onProcessFailure(item, cause)
}
