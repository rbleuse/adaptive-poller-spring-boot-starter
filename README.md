# Adaptive Poller Spring Boot Starter

Adaptive Poller runs one background poller per Spring Boot application context that declares a local handler. It reserves work up to the available capacity, processes items concurrently, and backs off when the source is empty or a claim fails.

**Kotlin only.** The starter supports Kotlin applications and requires a Kotlin `PollingHandler`. The handler API uses suspending functions for claiming, processing, and acknowledging work.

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

    override suspend fun claim(limit: Int): List<String> =
        mutableListOf<String>().also { tasks.drainTo(it, limit) }

    override suspend fun process(item: String) {
        println("Processing $item")
    }
}
```

Start your Spring Boot application. The poller prints `Processing one` and `Processing two` in either order. With no local handler, Spring skips poller creation. Multiple local handlers cause startup to fail, even if one is marked `@Primary`.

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

Use nullable injection as above when the poller can be disabled or no handler is registered. A handler can inject `PollingTrigger` and `PollingStatus` directly or through another bean. Both interfaces are available before the poller starts.

Signals are local to the application context. Multiple signals coalesce into one pending claim. A signal received during a claim requests a follow-up. If the poller must wait for capacity, the signal stays pending until the next claim. The refill threshold and maximum wait still apply, so a busy poller can group free slots into a single claim. Error backoff still runs to its deadline unless the poller stops.

Notifications wake idle and partial waits immediately by default. Set `adaptive-poller.min-wake-interval=25ms` to group early signals into one wake-up 25 ms after the wait begins. Later signals wake the poller immediately. An earlier polling deadline or a stop request takes precedence. Periodic polling finds work on other instances and after missed notifications.

## Configuration

The starter is enabled by default. Set `adaptive-poller.enabled` to `false` to disable it or `true` to enable it explicitly. These are the supported values.

| Property under `adaptive-poller` | Default | Effect |
| --- | --- | --- |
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

## Logging

Each claim gets a UUID in the SLF4J MDC under `pollId`. The poller and the handler share it for the claim, item processing, and outcome callbacks, including across coroutine dispatcher changes. Add `%X{pollId}` to your Logback pattern to display it. In Spring Boot, you can set `logging.pattern.level` to `"%5p [pollId=%X{pollId:--}]"`.

## Processing and shutdown

- `claim(limit)` calls are serialized. Return a stable list of at most `limit` non-null items. If the handler returns extra items, the poller submits the whole batch within the concurrency limit before claiming again.
- Each handler call waits for its child coroutines. A recoverable error in `process` or one of its children calls `onProcessFailure` for that item. Other workers and future claims continue. Keep work attached to the current coroutine context so the poller can track its outcome.
- `onProcessSuccess(item)` and `onProcessFailure(item, cause)` default to no-ops. Processing and callbacks can overlap other items and the next claim. Each item holds a slot through its callback. The poller calls the callback for the processing outcome and logs recoverable callback failures. Your application handles item retries and reconciliation, including when an acknowledgment fails. Schedule retries with a delay if a failed item would otherwise be immediately eligible for another claim.
- Each instance has its own concurrency limit. In a shared work source, reserve items atomically, persist their outcomes, and make processing idempotent. Leases or another recovery mechanism can recover work after crashes, failed acknowledgments, and forced cancellation.
- Configure I/O timeouts in the client used by the handler. A stuck claim prevents any further claims, and stuck processing or callbacks can occupy all slots.
- On Spring shutdown, `SmartLifecycle` stops new claims, wakes waits, and drains any admitted claim and its items and callbacks. Allow enough time with `spring.lifecycle.timeout-per-shutdown-phase`. If destruction starts before the drain finishes, the poller cancels outstanding coroutines. Processing that returns after cancellation skips its callback.
- If your handler or a resource it needs implements `SmartLifecycle`, give it a lower phase than the poller (`Int.MAX_VALUE`), for example `override fun getPhase() = 0`. Spring waits for the poller's phase to drain before stopping lower phases. Beans in the same phase can stop concurrently.
- A `VirtualMachineError` or `LinkageError` during a claim, dispatch, processing, callback or backoff ends the run and cancels outstanding work. This includes fatal errors found in causes or suppressed exceptions, even if a recoverable failure occurred first. Recoverable failures still follow the normal callback and backoff rules.

If Micrometer is present and Spring can select a `MeterRegistry`, the `adaptive.poller.in.flight` gauge reports occupied slots, including callbacks. Use a separate registry per poller if several contexts run their own pollers. The gauge has no context tag.

Inject `io.github.rbleuse.poller.status.PollingStatus` to observe a failure that ended the local polling loop. Its `failure` property exposes the first fatal cause reported by the run. Errors caught by the loop or a worker are visible while other workers are still cancelling. Starting a fresh run clears the status. Graceful shutdown and forced cancellation leave it clear on a healthy run. Applications can use this status in their own health checks. Use nullable injection if the poller is optional.

## Development

Use JDK 25 to build the starter and install JDK 17 for the runtime tests. Run `./gradlew check` to run tests on both JDKs, lint Kotlin and verify at least 80% coverage. Pull requests run the same checks. To build the JAR as well, run the full build.

```sh
./gradlew clean build
```

On Windows, run `./gradlew.bat clean build`. See [the build script](build.gradle.kts), [version catalog](gradle/libs.versions.toml), and [wrapper settings](gradle/wrapper/gradle-wrapper.properties) for toolchain and dependency versions.

## License

License terms are unspecified in this repository.
