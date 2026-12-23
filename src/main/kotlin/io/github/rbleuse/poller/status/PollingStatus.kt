package io.github.rbleuse.poller.status

/** Reports an unrecoverable stop of the local polling loop. */
interface PollingStatus {
    /**
     * The failure that ended the loop, if any. This is cleared when a new run starts.
     * A graceful stop or cancellation during shutdown does not set a failure.
     */
    val failure: Throwable?
}
