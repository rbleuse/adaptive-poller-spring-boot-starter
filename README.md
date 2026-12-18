# adaptive-poller-spring-boot-starter

Run one background poller per Spring Boot application. The poller reserves work up to the available capacity, processes items concurrently, and sleeps when the source is empty. Local notifications shorten the wait. Periodic polling still finds work after missed events and on other instances.

See [how the poller works](docs/adaptive-poller.md) for the claim loop, notifications, backoff and shutdown diagrams.

## Install

The minimum supported versions are **Spring Boot 4.0**, **Java 17**, and **Kotlin 2.2.21**. The build uses Gradle 9.9.4, Kotlin 2.5.0 (language and API level 2.2), Spring Boot 4.0.0 and a JDK 25 toolchain. The published Kotlin standard library and reflection dependencies use version 2.2.21. With JDKs 25 and 17 installed, run these commands in the starter directory.

The application supplies Spring Boot at runtime through its existing Boot starters and controls the Spring versions. The poller declares Spring Boot as a compile-only dependency.

```shell
./gradlew clean build
./gradlew publishToMavenLocal
```

Use `gradlew.bat` on Windows. The build runs the same tests on JDK 25 and JDK 17. For local development, add the published artifact to your application's `build.gradle.kts`.

```kotlin
repositories {
    mavenLocal()
    mavenCentral()
}

dependencies {
    implementation("io.github.rbleuse:adaptive-poller-spring-boot-starter:0.1.0-SNAPSHOT")
}
```

Register one Kotlin `PollingHandler` bean. With no handler the starter does nothing. Multiple handlers fail startup. The starter is enabled by default. Set `adaptive-poller.enabled` to `true` to enable it explicitly or `false` to disable it. The supported values are `true` and `false`.


## Kotlin

This small in-memory example uses a thread-safe queue. A durable application should atomically reserve its items and persist their outcomes.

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

    override suspend fun onProcessSuccess(item: String) {
        println("Completed $item")
    }

    override suspend fun onProcessFailure(item: String, cause: Throwable) {
        System.err.println("Failed $item: ${cause.message}")
    }
}
```

## Notify the poller

Inject `PollingTrigger` and call `trigger()` when work is ready. A required dependency makes startup fail if the poller is missing. Use `PollingTrigger?` and `trigger?.trigger()` only if the producer should also run when polling is disabled, the auto-configuration is excluded or no handler is registered.

```kotlin
import io.github.rbleuse.poller.trigger.PollingTrigger
import org.springframework.stereotype.Component

@Component
class WorkNotifications(private val trigger: PollingTrigger) {
    fun ready() {
        trigger.trigger()
    }
}
```

If work becomes available after a transaction commits, call `trigger()` from the application's after-commit listener.

Signals are local to the application context. A pending flag in a Kotlin `StateFlow` interrupts idle and partial waits and skips the refill window when capacity is available. Signals before the next claim coalesce. A signal during a claim requests one follow-up, so work arriving during a read is visible. When all slots are occupied, the flag stays set until a slot opens. Notifications never bypass error backoff.

By default, notifications wake the poller immediately. To group frequent inserts, set `adaptive-poller.min-wake-interval=25ms`. The window starts when an empty or partial wait begins. Signals received during the claim or the first 25 ms of that wait produce one follow-up at 25 ms. A signal arriving 900 ms into a longer wait wakes the poller immediately. Signals never extend the window. A shorter polling deadline or a stop request takes precedence. Full batches and error backoff are unaffected.

## Configuration

The following values show the defaults. If omitted, `refill-threshold` is the smaller of 10 and `max-concurrency`.

```yaml
adaptive-poller:
  enabled: true
  max-concurrency: 100
  refill-threshold: 10
  refill-max-wait: 100ms
  poll-interval: 1s
  min-wake-interval: 0ms
  idle-backoff:
    type: exponential
    initial-interval: 1s
    max-interval: 10s
    multiplier: 2.0
    increment: 1s
  error-backoff:
    type: exponential
    initial-interval: 1s
    max-interval: 10s
    multiplier: 2.0
    increment: 1s
```

| Claim result | Next attempt |
| --- | --- |
| Full batch | Wait for a free slot, then refill at the threshold or after `refill-max-wait`, whichever comes first. Set the wait to zero for immediate refill. |
| Partial batch | Wait up to `poll-interval` before checking capacity again. |
| Empty batch | Apply idle backoff. Work or a notification resets the sequence. |
| Claim exception | Apply error backoff while existing workers continue. A successful claim, including an empty one, resets the error sequence. |

Both policies accept `fixed`, `linear` and `exponential`. Fixed uses only `initial-interval`. Linear adds `increment` at each step. Exponential multiplies by `multiplier`. Growing delays stop increasing at `max-interval`.

Each duration used by the poller must be at least 1 ms and fit in a signed 64-bit millisecond count. Set `refill-max-wait` or `min-wake-interval` to zero to skip its wait. Positive durations shorter than 1 ms are invalid. For longer durations, any fractional millisecond is dropped.

Override either policy with a named Spring `BackOff` bean. The other policy still uses its properties.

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

A custom policy should return a fresh execution on each `start()`. If it throws, returns `STOP`, or supplies a nonpositive delay, the poller waits one `poll-interval` and starts a new sequence.

## Processing and shutdown

- `claim(limit)` calls are serialized. Return a stable list of at most `limit` non-null items. Even if a handler returns extra items, the poller processes the entire batch within the concurrency bound before claiming again.
- Processing and callbacks may run concurrently with other items and the next claim. A slot stays occupied through the callback. Both callbacks default to no-ops.
- A processing exception invokes `onProcessFailure`, where your application can log the cause. Successful processing invokes `onProcessSuccess`. The poller logs callback failures. A failed success callback never invokes `onProcessFailure` or automatically repeats processing. Handle item retries and reconciliation in your application.
- Each instance has its own concurrency limit. Coordinate reservations in the shared source and make processing idempotent. Use leases or another recovery mechanism for crashes, failed acknowledgments and forced cancellation.
- On Spring shutdown, `SmartLifecycle` stops new claims, wakes waits and drains the current claim, all returned items and their callbacks. Allow enough time with `spring.lifecycle.timeout-per-shutdown-phase`. If destruction proceeds before draining finishes, outstanding coroutines are cancelled and processing that returns after cancellation skips its callback. Use bounded I/O timeouts for blocking operations.

When Micrometer is present and Spring can select a `MeterRegistry`, the gauge `adaptive.poller.in.flight` reports occupied slots, including callbacks. Micrometer is optional.
