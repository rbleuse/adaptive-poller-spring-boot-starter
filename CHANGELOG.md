# Release notes

## Unreleased

**Breaking source and binary changes**

- Recompile every Java and Kotlin handler. Remove `suspend` from `claim`, `process`, `onProcessSuccess` and `onProcessFailure`. Java implementations can throw checked exceptions. The callbacks remain optional.
- The starter no longer generates a `pollId`. Set any required MDC keys in `claim` and leave them installed until return. The poller propagates that snapshot to processing and callbacks and restores the previous context. See [logging](README.md#logging).
- Review all child tasks. Wait for their completion and propagate errors before returning. Detached tasks can now cause premature acknowledgment. Add your own coroutine dependencies if your application still needs them.
- Remove injections of `PollingStatus` and adapt any health checks that depend on it. The occupied-slot gauge cannot distinguish idle from failed. The local `PollingTrigger` remains available.
- **Before deployment**, decide whether losing the poller should affect the entire application's liveness. Unexpected termination publishes Spring Boot `BROKEN` by default. Set `adaptive-poller.liveness.enabled=false` to opt out. The starter does not supervise or restart a failed poller. See [probe setup](README.md#liveness-and-kubernetes).
- While the poller job is active, a handler's `InterruptedException` or `CancellationException` is recoverable. A failed `claim` retries after backoff and a failed `process` reaches the item's failure callback. Use the Spring lifecycle to stop polling.
- If you tried the first hybrid version (`4787140`), the coordinator now suspends between claims. Worker rejection no longer triggers claim backoff. A cancelled queued job can retain its slot until the executor delivers it. Review any custom executors for silent discard or early shutdown.
- Review thread limits, I/O timeouts, shutdown grace periods and reservation recovery. The starter now uses a dedicated coordinator and up to `max-concurrency` worker threads. It follows Spring Boot's virtual thread setting on JDK 21+. Java 17 and Spring Boot 4.0 remain supported.
