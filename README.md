# Adaptive Poller Spring Boot Starter

Adaptive Poller runs one background poller per Spring Boot application context that declares a local handler. It reserves work up to the available capacity, processes items concurrently, and backs off when the source is empty or a claim fails.

Java and Kotlin handlers share a synchronous interface. Spring manages the executors. The starter uses Kotlin coroutines internally for timing and cancellation. The handler API needs no coroutine types. See [how the hybrid engine works](docs/adaptive-poller.md#hybrid-polling-engine). [Read the migration notes](CHANGELOG.md) before upgrading, especially if you use detached tasks or custom health checks.

## Install

The minimum supported versions are Kotlin 2.2.21, Spring Boot 4.0, and JDK 17. Your application provides Spring Boot at runtime through its existing starters and manages the Spring versions. The poller uses Spring Boot as a compile-only dependency.

Use JDK 25 to publish the starter from this checkout to your local Maven repository.

```sh
./gradlew publishToMavenLocal
```

On Windows, run `./gradlew.bat publishToMavenLocal`. In your application's `gradle.properties`, set `adaptivePollerVersion` to the `version` in the starter's [build.gradle.kts](build.gradle.kts). Add the dependency to your application's `build.gradle.kts`.

```kotlin
repositories {
    mavenLocal()
    mavenCentral()
}

val adaptivePollerVersion = providers.gradleProperty("adaptivePollerVersion").get()

dependencies {
    implementation("io.github.rbleuse:adaptive-poller-spring-boot-starter:$adaptivePollerVersion")
}
```

## Quick start

Add exactly one `PollingHandler` bean to your application. This example reserves items from a thread-safe in-memory queue.

```kotlin
import io.github.rbleuse.poller.handler.PollingHandler
import org.springframework.stereotype.Component
import java.util.concurrent.LinkedBlockingQueue

@Component
class TaskHandler : PollingHandler<String> {
    private val tasks = LinkedBlockingQueue(listOf("one", "two"))

    override fun claim(limit: Int): List<String> =
        mutableListOf<String>().also { tasks.drainTo(it, limit) }

    override fun process(item: String) {
        println("Processing $item")
    }
}
```

A Java handler can declare checked exceptions on all four methods. The two callbacks have JVM defaults.

```java
import io.github.rbleuse.poller.handler.PollingHandler;
import org.springframework.stereotype.Component;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;

@Component
class TaskHandler implements PollingHandler<String> {
    private final LinkedBlockingQueue<String> tasks = new LinkedBlockingQueue<>(List.of("one", "two"));

    @Override
    public List<String> claim(int limit) throws IOException {
        var batch = new java.util.ArrayList<String>();
        tasks.drainTo(batch, limit);
        return batch;
    }

    @Override
    public void process(String item) throws IOException {
        System.out.println("Processing " + item);
    }
}
```

Choose one handler and start your Spring Boot application. The poller prints `Processing one` and `Processing two` in either order. With no local handler, Spring skips poller creation. Multiple local handlers cause startup to fail, even if one is marked `@Primary`.

In a Spring context hierarchy, a child that inherits a handler does not start a second poller for it. A child that declares its own handler gets its own poller and backoff policies.

## Notify the poller

Inject `PollingTrigger` and call `trigger()` after making new work visible. If visibility depends on a transaction, signal from an after-commit listener.

```kotlin
import io.github.rbleuse.poller.trigger.PollingTrigger
import org.springframework.stereotype.Component

@Component
class WorkNotifications(private val trigger: PollingTrigger?) {
    fun ready() {
        trigger?.trigger()
    }
}
```

Use nullable injection as above when the poller can be disabled or no handler is registered. A handler can inject `PollingTrigger` directly or through another bean. The control bean exists before the poller starts.

Signals are local to the application context. Multiple signals coalesce into one pending claim. A signal received during a claim requests a follow-up. If the poller must wait for capacity, the signal stays pending until the next claim. The refill threshold and maximum wait still apply, so a busy poller can group free slots into a single claim. Error backoff still runs to its deadline unless the poller stops.

Notifications wake idle and partial waits immediately by default. Set `adaptive-poller.min-wake-interval=25ms` to group early signals into one wake-up 25 ms after the wait begins. Later signals wake the poller immediately. An earlier polling deadline or a stop request takes precedence. Periodic polling finds work on other instances and after missed notifications.

## Configuration

The starter is enabled by default. Set `adaptive-poller.enabled` to `false` to disable it or `true` to enable it explicitly. These are the supported values.

| Property under `adaptive-poller` | Default | Effect |
| --- | --- | --- |
| `liveness.enabled` | `true` | Set Spring Boot liveness to `BROKEN` if the poller fails unexpectedly. |
| `max-concurrency` | `100` | Maximum simultaneous items per poller, including their callbacks. |
| `refill-threshold` | Smaller of `10` and `max-concurrency` | Free slots needed to refill immediately. Must be between `1` and `max-concurrency`. |
| `refill-max-wait` | `100ms` | Maximum wait for the refill threshold once a slot is free. Use `0ms` to refill as soon as capacity is available. |
| `poll-interval` | `1s` | Wait after a partial batch and fallback delay for a custom backoff. |
| `min-wake-interval` | `0ms` | Initial part of an empty or partial wait during which signals are grouped. |
| `idle-backoff` | Exponential, `1s` to `10s`, multiplier `2.0` | Delay after an empty claim. A nonempty claim or a consumed signal resets the sequence. |
| `error-backoff` | Exponential, `1s` to `10s`, multiplier `2.0` | Delay after a recoverable claim failure. A successful claim resets the sequence, even when it returns no items. |

After a full batch, the next claim waits for capacity and follows the refill settings. See the [poller design](docs/adaptive-poller.md) for the claim loop, notification timing, backoff, and shutdown.

Both backoff policies accept `type` values `fixed`, `linear`, and `exponential`. All use `initial-interval` (default `1s`). Linear adds `increment` (default `1s`) per step. Exponential applies `multiplier` (default `2.0`). Both growing policies cap the delay at `max-interval` (default `10s`).

Durations used by the poller must be at least `1ms` and fit in a signed 64-bit millisecond count. `refill-max-wait` and `min-wake-interval` also accept `0ms`. Positive durations shorter than `1ms` are invalid. Longer durations are truncated to whole milliseconds.

Override either policy with a named Spring `BackOff` bean in the same context. Each policy without an override uses its own properties.

```kotlin
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.util.backoff.BackOff
import org.springframework.util.backoff.FixedBackOff

@Configuration(proxyBeanMethods = false)
class PollingPolicies {
    @Bean
    fun adaptivePollerIdleBackOff(): BackOff = FixedBackOff(500, FixedBackOff.UNLIMITED_ATTEMPTS)

    @Bean
    fun adaptivePollerErrorBackOff(): BackOff = FixedBackOff(2000, FixedBackOff.UNLIMITED_ATTEMPTS)
}
```

A custom policy should return a fresh execution from each `start()`. If it throws a recoverable exception, returns `STOP`, or supplies a nonpositive delay, the poller waits one `poll-interval` and creates a fresh execution the next time it needs the policy.

## Threads and parallelism

The coordinator serializes claims on `adaptivePollerCoordinatorExecutor`. Both Spring executors are adapted with `asCoroutineDispatcher()`. The coordinator frees its thread during polling delays and capacity waits. It can resume on a different thread. Each worker task runs on `adaptivePollerWorkerExecutor` and owns one slot from submission through its callback. By default the coordinator has one platform thread and workers use a fixed pool sized to `max-concurrency`. Size the limit for your client connection pools and remember that each application instance has its own poller.

On JDK 21 or later, set `spring.threads.virtual.enabled=true` to run each executor submission on a virtual thread. The same slot limit applies. Set `spring.main.keep-alive=true` in a non-web application if no other thread keeps the JVM alive.

To replace either executor, supply a local `Executor` bean with the corresponding name and `@Bean(defaultCandidate = false)`. Keep a dedicated asynchronous coordinator separate from the workers. Accept work during shutdown until the poller drains. Run every accepted `Runnable` once, including cancelled continuations, and throw `RejectedExecutionException` on rejection. Do not cast submissions to `Future` or silently cancel them. Inline execution, silent discard and a second blocking concurrency limit can stall polling. For a Spring thread pool, enable `setAcceptTasksAfterContextClose(true)` and keep the executor in a lower lifecycle phase. Keep the application's `applicationTaskExecutor` for its own tasks and `@Async` calls.

## Logging

The application owns the MDC. The poller captures the SLF4J map active at startup, including a Kotlin `MDCContext` installed on that thread. A claim can add, replace or remove any keys. When `claim` returns, the poller copies its entire map to each item and its success or failure callback. It generates no identifiers. Each claim starts with the original map, even after empty or failed attempts. Reused threads recover their previous context.

```kotlin
override fun claim(limit: Int): List<Task> {
    MDC.put("batch", batchName())
    MDC.put("tenant", currentTenant())
    return repository.reserve(limit)
}
```

Keep the keys installed until `claim` returns. Values confined to a nested scope that has already exited are gone by then. A trigger only wakes the poller and carries no request context.

The starter controls its own children. For coroutines launched by your handler, install `MDCContext()` when entering the coroutine scope, for example `runBlocking(MDCContext()) { ... }` with the application's own `kotlinx-coroutines-slf4j` dependency. For Java tasks, raw threads, `CompletableFuture` and `@Async`, propagate the map explicitly or use a decorated executor.

For child work, install a decorator like this on a **separate** child executor before initialization. Compose it with any existing decorator. Waiting for children on a saturated poller pool can deadlock.

```kotlin
import org.slf4j.MDC
import org.springframework.core.task.TaskDecorator

val copyMdc = TaskDecorator { task ->
    val captured = MDC.getCopyOfContextMap()
    Runnable {
        val previous = MDC.getCopyOfContextMap()
        try {
            if (captured == null) MDC.clear() else MDC.setContextMap(captured)
            task.run()
        } finally {
            if (previous == null) MDC.clear() else MDC.setContextMap(previous)
        }
    }
}
```

For example, configure a child `ThreadPoolTaskExecutor` with `child.setTaskDecorator(copyMdc)`. Inside `process`, use `child.submit(Runnable { handle(item) }).get()` with bounded client timeouts. Wait for all children and propagate failures before returning from any handler method.

## Processing and shutdown

- `claim(limit)` calls are serialized. Return a stable list of at most `limit` non-null items. If the handler returns extra items, the poller submits the whole batch within the concurrency limit before claiming again.
- A normal return means the method has finished. Detached work risks premature acknowledgment. A recoverable failure thrown by `process` leads to `onProcessFailure` for that item. Other workers and future claims continue.
- `onProcessSuccess(item)` and `onProcessFailure(item, cause)` default to no-ops. Processing and callbacks can overlap other items and the next claim. Each item holds a slot through its callback. The poller calls the callback for the processing outcome and logs recoverable callback failures. Your application handles item retries and reconciliation, including when an acknowledgment fails. Schedule retries with a delay if a failed item would otherwise be immediately eligible for another claim.
- Each instance has its own concurrency limit. In a shared work source, reserve items atomically, persist their outcomes, and make processing idempotent. Leases or another recovery mechanism can recover work after crashes, failed acknowledgments, and forced cancellation.
- Configure I/O timeouts in the client used by the handler. A stuck claim prevents any further claims, and stuck processing or callbacks can occupy all slots.
- On Spring shutdown, `SmartLifecycle` stops new claims, wakes waits, and drains any admitted claim and its items and callbacks. Allow enough time with `spring.lifecycle.timeout-per-shutdown-phase`. If destruction starts before the drain finishes, the poller cancels its job and requests interruption of running tasks. Spring manages executor shutdown. A cancelled task still in the queue skips the handler when delivered. It can hold its slot and delay completion until then. An I/O operation may ignore interruption. A late return skips its callback. Reclaim abandoned reservations, including rejected submissions, through leases or equivalent recovery. Set Kubernetes `terminationGracePeriodSeconds` long enough to cover the application's entire shutdown.
- If your handler or a resource it needs implements `SmartLifecycle`, give it a lower phase than the poller (`Int.MAX_VALUE`), for example `override fun getPhase() = 0`. Spring waits for the poller's phase to drain before stopping lower phases. Beans in the same phase can stop concurrently.
- If the executor rejects a worker, the dispatcher cancels that item. It receives no processing or callback, releases its slot on job completion and does not trigger claim error backoff. Monitor rejection warnings and ensure reservations can expire. An unexpected coordinator rejection at startup or on resumption stops polling and publishes `BROKEN` when liveness is enabled.
- While the poller job is active, a handler's `InterruptedException` or `CancellationException` follows the same rules as other recoverable failures. A failed `claim` retries after the error backoff. A failed `process` calls `onProcessFailure` for that item. Other items keep running. Cancellation during destruction leaves liveness unchanged.
- A `VirtualMachineError` or `LinkageError` during a claim, dispatch, processing, callback or backoff ends the run and cancels outstanding work. This includes fatal errors found in causes or suppressed exceptions, even if a recoverable failure occurred first. Recoverable failures still follow the normal callback and backoff rules.

If Micrometer is present and Spring can select a `MeterRegistry`, the `adaptive.poller.in.flight` gauge reports occupied slots, including callbacks. Use a separate registry per poller if several contexts run their own pollers. The gauge has no context tag.

An idle and a failed poller can both have zero occupied slots. Use liveness to detect unexpected termination.

## Liveness and Kubernetes

By default a fatal failure or an unexpected coordinator exit publishes `LivenessState.BROKEN` immediately through Spring Boot. This works without Actuator. Empty queues, retries, recoverable errors and requested shutdown leave liveness alone. The poller never changes readiness, terminates the JVM or publishes `CORRECT`. A hung call can leave the loop alive, so enforce timeouts independently.

Liveness applies to the entire application. Restarting the poller in the same JVM does not clear a published failure. If you prefer local recovery, set `adaptive-poller.liveness.enabled=false` **before deployment**. Failure logging and shutdown still apply.

For HTTP probes, add Actuator and a web server in the application. Enable `management.endpoint.health.probes.enabled=true`, retain `livenessState` in a customized liveness group and allow the kubelet to reach the endpoint. Example container configuration for the default management path on port 8080 follows.

```yaml
livenessProbe:
  httpGet:
    path: /actuator/health/liveness
    port: 8080
  periodSeconds: 10
  timeoutSeconds: 2
  failureThreshold: 3
```

With standard mappings the response changes from 200 to 503. Three consecutive failures here prompt the kubelet to restart the container in the same Pod according to its restart policy. An event alone or a readiness probe alone cannot trigger that restart. Avoid probing aggregate health that includes external services. Adjust thresholds, use a startup probe for slow applications and alert on repeated restarts.

## Development

Use JDK 25 to build the starter and install JDKs 17 and 21 for runtime tests. `./gradlew check` runs the test suite on all three JDKs, checks Kotlin formatting and enforces 80% minimum coverage. The suite includes Java and Kotlin handler tests. The [liveness tests](src/test/kotlin/io/github/rbleuse/poller/LivenessTest.kt) verify Spring Boot availability events without Actuator or a web server.

The default test baseline is Boot 4.0.0. CI also runs `./gradlew check -PtestBootVersion=4.1.0` and `./gradlew check -PtestBootVersion=4.2.0`. See the [performance comparison](docs/benchmark/README.md) for the migration measurements. To build the JAR as well, run the full build.

```sh
./gradlew clean build
```

On Windows, run `./gradlew.bat clean build`. See [the build script](build.gradle.kts), [version catalog](gradle/libs.versions.toml), and [wrapper settings](gradle/wrapper/gradle-wrapper.properties) for toolchain and dependency versions.

## License

License terms are unspecified in this repository.
