package io.github.rbleuse.poller

import java.util.IdentityHashMap

private val Throwable.isFatal: Boolean get() = this is VirtualMachineError || this is LinkageError

internal fun Throwable.rethrowIfFatal() {
    if (isFatal) throw this
    if (cause == null && suppressedExceptions.isEmpty()) return

    // Coroutines can wrap the first failure and attach other child failures as suppressed exceptions.
    val pending = ArrayDeque<Throwable>()
    val seen = IdentityHashMap<Throwable, Boolean>()
    pending.add(this)
    while (pending.isNotEmpty()) {
        val failure = pending.removeLast()
        if (failure.isFatal) throw failure
        if (seen.put(failure, true) != null) continue
        failure.cause?.let(pending::add)
        pending.addAll(failure.suppressedExceptions)
    }
}
