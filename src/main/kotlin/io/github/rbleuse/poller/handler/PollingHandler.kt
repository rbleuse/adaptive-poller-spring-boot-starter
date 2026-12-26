package io.github.rbleuse.poller.handler

/**
 * Reserves and processes work using suspending functions.
 *
 * The poller serializes calls to [claim]. Processing and callbacks can run concurrently for
 * different items and can overlap a later claim. Each item occupies one slot through its callback.
 * Each call runs in its own coroutine scope and waits for its child coroutines. Failures from
 * those children follow the same rules as failures thrown directly by the handler.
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
     * Persistent reservations must be recoverable after a crash, forced cancellation, or failed
     * acknowledgment. Use expiring leases or another recovery mechanism that works without callbacks.
     *
     * @param limit maximum number of items to reserve, based on the poller's free slots
     * @return a stable snapshot of the reserved items, or an empty list when no work is available
     */
    suspend fun claim(limit: Int): List<T>

    /**
     * Processes a reserved item and returns when processing is complete.
     * Returning normally while its coroutine is active leads to [onProcessSuccess]. A recoverable
     * processing failure while its coroutine is active leads to [onProcessFailure].
     *
     * @param item reserved item to process
     */
    suspend fun process(item: T)

    /**
     * Acknowledges a successfully processed item. The default implementation does nothing.
     * The poller logs recoverable failures in this callback.
     *
     * @param item successfully processed item
     */
    suspend fun onProcessSuccess(item: T) {}

    /**
     * Handles a failure from [process]. The handler owns the retry policy for individual items.
     * If the item is eligible for another attempt, schedule it with a delay to avoid an immediate retry loop.
     * The handler can log the cause if needed. The default implementation does nothing.
     *
     * @param item item whose processing failed
     * @param cause processing failure
     */
    suspend fun onProcessFailure(
        item: T,
        cause: Throwable,
    ) {}
}
