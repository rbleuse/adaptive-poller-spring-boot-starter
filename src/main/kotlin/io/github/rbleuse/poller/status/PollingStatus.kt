package io.github.rbleuse.poller.status

/** Reports an unrecoverable stop of the local polling loop. */
interface PollingStatus {
    /**
     * The first failure reported by the polling run, cleared on a fresh run.
     * The loop and workers can report failures while other workers are still cancelling.
     * A graceful stop or cancellation during shutdown does not set a failure.
     */
    val failure: Throwable?
}
