package io.github.rbleuse.poller.handler

/**
 * Reserves and processes work synchronously.
 *
 * The poller serializes calls to [claim]. Processing and callbacks can run concurrently for
 * different items and can overlap a later claim. Each item occupies one slot through its callback.
 * A normal return means the method's work is complete. Wait for any child tasks and propagate
 * their failures before returning. Detached work may be acknowledged prematurely.
 * Handlers should bound their I/O, including in callbacks. A stalled claim delays all subsequent
 * claims, and a stalled worker or callback holds its slot until it finishes.
 * A [VirtualMachineError] or [LinkageError] stops polling and cancels outstanding work,
 * even when wrapped as a cause or suppressed by another failure.
 *
 * @param T type of work item reserved by this handler
 */
interface PollingHandler<T : Any> {
    /**
     * Reserves available work so other consumers cannot claim the same items.
     * The SLF4J MDC map visible at return is passed to the workers for this batch.
     * The poller restores the original context between claims.
     * Persistent reservations must be recoverable after a crash, forced cancellation, or failed
     * acknowledgment. Use expiring leases or another recovery mechanism that works without callbacks.
     *
     * @param limit maximum number of items to reserve, based on the poller's free slots
     * @return a stable snapshot of the reserved items, or an empty list when no work is available
     */
    @Throws(Exception::class)
    fun claim(limit: Int): List<T>

    /**
     * Processes a reserved item and returns when processing is complete.
     * Returning normally leads to [onProcessSuccess]. A recoverable
     * processing failure leads to [onProcessFailure].
     *
     * @param item reserved item to process
     */
    @Throws(Exception::class)
    fun process(item: T)

    /**
     * Acknowledges a successfully processed item. The default implementation does nothing.
     * The poller logs recoverable failures in this callback.
     *
     * @param item successfully processed item
     */
    @Throws(Exception::class)
    fun onProcessSuccess(item: T) {}

    /**
     * Handles a failure from [process]. The handler owns the retry policy for individual items.
     * If the item is eligible for another attempt, schedule it with a delay to avoid an immediate retry loop.
     * The handler can log the cause if needed. The default implementation does nothing.
     *
     * @param item item whose processing failed
     * @param cause processing failure
     */
    @Throws(Exception::class)
    fun onProcessFailure(
        item: T,
        cause: Throwable,
    ) {}
}
