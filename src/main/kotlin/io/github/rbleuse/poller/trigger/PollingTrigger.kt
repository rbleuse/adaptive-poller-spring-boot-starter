package io.github.rbleuse.poller.trigger

/** Signals the local poller that new work may be available. */
fun interface PollingTrigger {
    /**
     * Requests a poll without waiting for a claim or processing. Pending signals can coalesce into
     * one claim. During idle and partial waits, min-wake-interval optionally groups early signals.
     * The poller still observes its concurrency limit, refill settings, and any active error backoff.
     */
    fun trigger()
}
