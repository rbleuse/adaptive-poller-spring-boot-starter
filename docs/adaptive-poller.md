# AdaptivePoller

## Hybrid polling engine

The public contract is synchronous. Java and Kotlin handlers can block while the poller controls concurrency. A single run owns its coroutine jobs.

| Responsibility | Owner |
| --- | --- |
| Thread type, executor creation, task decorators, pool shutdown | Spring Boot builders and dedicated Spring beans |
| Startup, shutdown timeout and application liveness | Spring lifecycle and availability events |
| Waiting, wake-ups and completion of a batch | Internal coroutine jobs, `MutableStateFlow`, `first` and timeouts |
| Admission, refill, idle and error delays, fatal error classification | Poller |
| Reservations, client timeouts, retries, MDC keys and any work spawned by a handler | Application |

### How the dispatchers work

- Spring owns both executors. The poller adapts them with `asCoroutineDispatcher()`. The coordinator launches once and suspends while waiting for capacity, a signal or a deadline. The executor can run another task during that wait. A platform pool can keep an idle thread alive.
- Each item runs in a child job on the worker dispatcher with the batch MDC. The job returned by the coordinator's `launch` tracks the entire run, including its children. Completing a worker releases its slot.
- The poller checks its own job after each handler call. A client can throw `CancellationException` or `InterruptedException` while the job is active. The coordinator retries a failed claim after backoff. A worker reports a failed item to `onProcessFailure` with the original cause. Both paths leave other workers running.
- Spring's `stop(callback)` registers a completion handler. The only production `runBlocking` bridges the synchronous `stop()` to `job.join()`, outside the lifecycle lock.
- Normal shutdown closes admission and waits for children. Destruction cancels the parent job and `runInterruptible` requests interruption. A handler that ignores interruption can outlive Spring's grace period. A late return skips its callback. Applications need bounded I/O and recoverable leases.
- The first fatal failure cancels siblings and publishes `BROKEN` by default, even while another worker is unwinding. A handler that never returns can still stall the loop without a fatal error. See [probe configuration](#kubernetes-probe).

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

Both backoff policies accept `type` values `fixed`, `linear`, and `exponential`. All use `initial-interval` (default `1s`). Linear adds `increment` (default `1s`) per step. Exponential applies `multiplier` (default `2.0`). Both growing policies cap the delay at `max-interval` (default `10s`).

Durations used by the poller must be at least `1ms` and fit in a signed 64-bit millisecond count. `refill-max-wait` and `min-wake-interval` also accept `0ms`. Positive durations shorter than `1ms` are invalid. Longer durations are truncated to whole milliseconds.

On JDK 21+, `spring.threads.virtual.enabled=true` selects virtual threads for both poller executors. For a non-web application, set `spring.main.keep-alive=true` if no other thread keeps the JVM alive.

## 1. Startup

[AdaptivePollerAutoConfiguration](../src/main/kotlin/io/github/rbleuse/poller/configuration/AdaptivePollerAutoConfiguration.kt) creates one poller per enabled context with exactly one local `PollingHandler`. A child context that only inherits a handler does not create another poller. The handler can inject `PollingTrigger` through a separate `PollerControl` bean. The starter registers the handler as a lifecycle dependency and resolves it by name on each new run. A prototype handler gets a fresh instance on restart. Each run starts with all slots free and both backoff sequences reset.

```mermaid
---
config:
  theme: dark
  themeCSS: "* { font-family: 'Segoe UI', sans-serif !important; }"
  flowchart:
    curve: linear
    nodeSpacing: 28
    rankSpacing: 42
  themeVariables:
    fontFamily: "Segoe UI, sans-serif"
    lineColor: "#a3a8af"
    edgeLabelBackground: "#181818"
---
flowchart TB
    config{"adaptive-poller.enabled<br/>true or unset?"}:::control
    handlers{"Local PollingHandler beans?"}:::control
    skip("Skip auto-configuration"):::base
    fail("Fail startup"):::failure
    create("⚙ <b>adaptivePoller()</b><br/>Register the local handler dependency<br/>and connect the control and settings"):::base
    metrics{"Micrometer present and<br/>a registry selected by ifUnique?"}:::control
    gauge("Register adaptive.poller.in.flight<br/>after singleton initialization"):::base
    ready("Start the lifecycle handler, if applicable"):::base
    start("▶ Resolve the handler, create a fresh Poller<br/>and submit the coordinator"):::base

    config -->|"Yes"| handlers
    config -->|"No"| skip
    handlers -->|"None"| skip
    handlers -->|"Multiple"| fail
    handlers -->|"One"| create
    pools("Build dedicated Spring executors<br/>Platform pools or virtual threads"):::base
    create --> pools --> metrics
    metrics -->|"Yes"| gauge
    metrics -->|"No"| ready
    gauge --> ready
    ready --> start

    classDef base fill:#232528,stroke:#73849b,stroke-width:2px,color:#fff
    classDef control fill:#1b2433,stroke:#6895d0,stroke-width:2px,color:#fff
    classDef failure fill:#311919,stroke:#ee4040,stroke-width:2px,color:#fff
```

Spring Boot selects the platform or virtual thread builders. The starter reserves `adaptivePollerCoordinatorExecutor` for serialized claims and `adaptivePollerWorkerExecutor` for processing and callbacks. Spring manages their lifecycle. Both beans use `defaultCandidate = false` so ordinary application tasks keep their own executor. With Spring Boot's default settings, a conflicting bean name fails startup.

On platform threads the coordinator uses one thread and the worker pool is sized to `max-concurrency`. Virtual threads use the same limit on occupied slots.

### Java handler

Register one handler per application context. All four methods support checked exceptions, and the two callbacks have default implementations.

```java
import io.github.rbleuse.poller.handler.PollingHandler;
import org.springframework.stereotype.Component;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;

@Component
class TaskHandler implements PollingHandler<String> {
    private final LinkedBlockingQueue<String> tasks = new LinkedBlockingQueue<>(List.of("one", "two"));

    @Override
    public List<String> claim(int limit) throws Exception {
        var batch = new java.util.ArrayList<String>();
        tasks.drainTo(batch, limit);
        return batch;
    }

    @Override
    public void process(String item) throws Exception {
        System.out.println("Processing " + item);
    }
}
```

## 2. Claim and refill

[Poller.run()](../src/main/kotlin/io/github/rbleuse/poller/Poller.kt) serializes claims. The default limit is 100 occupied slots per poller, including callbacks. A full batch is relative to the capacity captured for that particular claim.

```mermaid
---
config:
  theme: dark
  themeCSS: "* { font-family: 'Segoe UI', sans-serif !important; }"
  flowchart:
    curve: linear
    wrappingWidth: 320
    nodeSpacing: 28
    rankSpacing: 44
  themeVariables:
    fontFamily: "Segoe UI, sans-serif"
    lineColor: "#a3a8af"
    edgeLabelBackground: "#181818"
---
flowchart TB
    slots("⏱ <b>awaitClaimCapacity()</b><br/>Wait if all slots are occupied.<br/>Below the refill threshold, wait for the<br/>threshold, timeout or stop."):::control
    snapshot("Check stop, snapshot free slots<br/>and consume any pending signal"):::control
    drain("Exit the claim loop<br/>Wait for active workers"):::base
    claim("<b>pollOnce(limit)</b><br/>Call handler.claim(limit) and capture the MDC"):::base
    reset("Reset error backoff after a successful claim"):::base
    empty("⏱ <b>Wait up to idle.next()</b>"):::wait
    batch("⚙ <b>handleBatch()</b><br/>Reset idle backoff and reserve a slot before each submission"):::work
    partial("⏱ <b>Wait up to poll-interval</b>"):::wait
    retry("Log the failure and wait<br/>for the next error delay"):::failure
    fatal("Record the first failure and interrupt siblings<br/>Publish BROKEN if enabled"):::failure

    slots --> snapshot
    snapshot -->|"Stopped"| drain
    snapshot -->|"Running. A consumed signal resets idle backoff."| claim
    claim -->|"Returned a batch"| reset
    claim -->|"Recoverable failure"| retry
    reset -->|"Empty"| empty
    reset -->|"Nonempty"| batch
    batch -->|"Batch size at least the requested limit"| slots
    batch -->|"Batch size below the requested limit"| partial
    batch -->|"Recoverable batch iteration failure"| retry
    empty & partial -->|"Timeout, eligible signal or stop()"| slots
    retry -->|"Timeout or stop()"| slots
    claim & batch & empty & retry -.->|"Fatal error in the failure, a cause or a suppressed exception"| fatal

    classDef base fill:#232528,stroke:#73849b,stroke-width:2px,color:#fff
    classDef control fill:#1b2433,stroke:#6895d0,stroke-width:2px,color:#fff
    classDef work fill:#17271e,stroke:#159650,stroke-width:2px,color:#fff
    classDef wait fill:#2d2115,stroke:#e88b13,stroke-width:2px,color:#fff
    classDef failure fill:#311919,stroke:#ee4040,stroke-width:2px,color:#fff
```

A private `MutableStateFlow` holds free slots, the pending signal, the stop flag and the first failure. Only the coordinator consumes slots. It waits with `first` and `withTimeoutOrNull`, including in virtual-time tests. The pause and refill use separate deadlines. With a 50 ms partial pause followed by one free slot below threshold, a 100 ms refill expires at 150 ms if capacity stays unchanged.

By default the refill threshold is the smaller of 10 and `max-concurrency`. The 100 ms refill window starts when `awaitClaimCapacity()` observes the first free slot below that threshold. At zero capacity the loop waits for a slot or a stop request. A signal stays pending through the refill wait. Setting `refill-max-wait` to zero skips the window.

`claim(limit)` should return a stable list of at most `limit` items. If it returns extra items, `handleBatch()` waits for slots as needed and submits the entire batch before the loop considers another claim. Workers already launched can continue during the next claim or an error delay, including after a failure iterating the batch. A `VirtualMachineError` or `LinkageError` ends the run, including when a custom backoff throws it or when it appears as a cause or suppressed exception. The poller publishes the failure before it waits for cancelled workers to finish.

## 3. Local notifications

The application calls [PollingTrigger.trigger()](../src/main/kotlin/io/github/rbleuse/poller/trigger/PollingTrigger.kt) when new work becomes visible. `PollerControl` implements this interface and forwards the signal to the current `Poller` when one exists. If visibility depends on a transaction, the application calls it after commit.

```mermaid
---
config:
  theme: dark
  themeVariables:
    fontFamily: "Segoe UI, sans-serif"
  sequence:
    mirrorActors: false
    actorMargin: 40
---
sequenceDiagram
    participant A as Application
    participant T as PollerControl (PollingTrigger)
    participant P as Poller
    participant H as PollingHandler

    P->>P: Snapshot free slots and consume any pending signal
    P->>H: claim(limit)
    loop Signals while the claim is in progress
        A->>T: trigger()
        T->>P: trigger() sets pending = true
    end
    H-->>P: Claim returns or throws
    alt Empty batch or a partial batch after dispatch
        Note over P: ⏱ Start the pause and any min-wake-interval window together.
        opt More signals during the window
            A->>T: trigger()
            T->>P: Keep pending = true without restarting the window
        end
        Note over P: Once the window ends, a pending signal ends the pause.<br/>The pause deadline or stop can end it earlier.
    else Full batch after dispatch
        Note over P: Proceed directly to the capacity check.
    else Recoverable claim or batch iteration failure
        Note over P: Error backoff waits for its deadline or stop.
    end
    opt Loop continues
        P->>P: Wait for capacity, consume pending and reset idle backoff
        P->>H: claim(current free slots)
    end
```

With `min-wake-interval: 0ms` (the default), a signal interrupts an empty or partial wait immediately. With `25ms`, signals at 5 ms and 20 ms into the same pause cause one wake-up at 25 ms. A first signal at 30 ms wakes the poller at 30 ms. A 10 ms polling deadline still fires at 10 ms. Full batches never enter this pause.

Signals coalesce until the next request snapshot. A signal arriving after that snapshot belongs to the following claim. The pending flag stays set while capacity is full, a refill is waiting, or an error delay is active. When the application sends no signal, timeouts still drive polling.

## 4. Processing and callbacks

Each worker holds one slot from before it starts until completion, including its callback. The gauge tracks these occupied slots. The [poller](../src/main/kotlin/io/github/rbleuse/poller/Poller.kt) reserves a slot before launching each child. A worker executes `process` and the appropriate callback in the same task. The handler must wait for any child tasks and propagate their failures. A detached task can finish after acknowledgment. A recoverable callback failure is logged once, without a fallback callback.

The poller captures the caller's MDC at startup. Each claim has its own `MDCContext` and supplies the entire map visible at return to its workers. The coroutine context restores the previous map on each thread. Set application keys such as `pollId` inside `claim` and keep them until it returns. For child work created by a handler, pass `MDCContext()` to coroutines or use a separate executor with an MDC task decorator. Wait for the child work to complete before returning.

```mermaid
---
config:
  theme: dark
  themeCSS: "* { font-family: 'Segoe UI', sans-serif !important; }"
  flowchart:
    curve: linear
    nodeSpacing: 28
    rankSpacing: 42
  themeVariables:
    fontFamily: "Segoe UI, sans-serif"
    lineColor: "#a3a8af"
    edgeLabelBackground: "#181818"
---
flowchart TB
    take("Reserve a slot and submit a child job"):::control
    processItem("⚙ <b>process(item)</b>"):::work
    success("<b>onProcessSuccess(item)</b>"):::work
    failure("<b>onProcessFailure(item, cause)</b>"):::failure
    log("Log callback failure"):::failure
    fatal("Record the first failure and interrupt siblings<br/>Publish BROKEN if enabled"):::failure
    release("Release the slot exactly once<br/>when the child job completes"):::control

    take --> processItem
    take -.->|"Cancelled before start or rejected with RejectedExecutionException"| release
    take -.->|"Other submission failure while running"| fatal
    processItem -->|"Processing succeeded and worker active"| success
    processItem -->|"Recoverable failure and worker active"| failure
    processItem & success & failure -.->|"Worker cancelled without a fatal error"| release
    processItem & success & failure -.->|"Fatal error in the failure, a cause or a suppressed exception"| fatal
    fatal --> release
    success & failure -->|"Callback completes"| release
    success & failure -->|"Recoverable callback failure"| log
    log --> release

    classDef control fill:#1b2433,stroke:#6895d0,stroke-width:2px,color:#fff
    classDef work fill:#17271e,stroke:#159650,stroke-width:2px,color:#fff
    classDef failure fill:#311919,stroke:#ee4040,stroke-width:2px,color:#fff
```

Both callbacks default to no-ops. The application owns retries for individual items, including recovery when a callback fails and delaying retries when an item would otherwise be immediately claimable again. If the worker executor throws `RejectedExecutionException`, the dispatcher cancels that child. The handler and callbacks are skipped for that item. Polling continues with the normal capacity rules. There is no claim error backoff for that rejection.

Both executors use the same adapter. While polling is active, any failure submitting the coordinator stops the run, including rejection at startup, on a signal or at a deadline. A worker submission failure also stops the run unless it is a `RejectedExecutionException`. For example, a `TaskDecorator` can throw an `IllegalStateException` before the task starts. The poller records the original cause, cancels the run and reports `BROKEN` when enabled. A requested stop suppresses liveness reporting for submission failures.

The adapter passes submission failures to the coroutine dispatcher as `RejectedExecutionException` so cancelled continuations can finish cleanup and release occupied slots. Cancelling the run before handing off a failed coordinator submission also prevents a timeout from masking the failure and starting another claim on a fallback thread. The [lifecycle tests](../src/test/kotlin/io/github/rbleuse/poller/AdaptivePollerTest.kt) cover both submission paths.

A queued child can finish cancellation when the executor delivers its continuation. The job can remain incomplete and its slot occupied until then. Silently discarding an accepted task may prevent the run from completing. Use recoverable reservations for rejected work, forced cancellation and crashes.

## 5. Time between claims

With default settings and no signals, the first six claims in the [virtual-time test](../src/test/kotlin/io/github/rbleuse/poller/PollerTest.kt) return empty batches, the seventh returns one item and the next claims return empty batches again. Each bar shows the interval after the claim on the horizontal axis.

```mermaid
---
config:
  theme: dark
  themeCSS: ".bar-plot-0 rect:nth-of-type(7) { fill: #159650 !important; stroke: #159650 !important; }"
  xyChart:
    width: 800
    height: 340
  themeVariables:
    fontFamily: "Segoe UI, sans-serif"
    xyChart:
      backgroundColor: "#181818"
      titleColor: "#ffffff"
      xAxisTitleColor: "#f1f5f9"
      yAxisTitleColor: "#f1f5f9"
      xAxisLabelColor: "#d1d5db"
      yAxisLabelColor: "#d1d5db"
      xAxisLineColor: "#66717e"
      yAxisLineColor: "#66717e"
      xAxisTickColor: "#66717e"
      yAxisTickColor: "#66717e"
      plotColorPalette: "#658fc7"
---
xychart-beta
    title "Default wait between claims without signals"
    x-axis "Completed claim (7 returned a partial batch)" [1, 2, 3, 4, 5, 6, 7, 8, 9]
    y-axis "Time until next claim (s)" 0 --> 10
    bar [1, 2, 4, 8, 10, 10, 1, 1, 2]
```

Blue bars show idle backoff after empty batches. The green bar shows the polling interval after the partial batch.

With the default [backoff settings](../src/main/kotlin/io/github/rbleuse/poller/configuration/AdaptivePollerProperties.kt), both idle and error delays double from 1 s to a maximum of 10 s. The sequences advance independently. A nonempty batch or a consumed notification resets the idle sequence. Any successful claim, including an empty one, resets the error sequence. The partial batch in the chart resets idle backoff and waits up to `poll-interval` (1 s by default).

To customize delays, declare a local Spring `BackOff` bean named `adaptivePollerIdleBackOff` or `adaptivePollerErrorBackOff`. Each call to `start()` should create a fresh execution. If a custom policy returns a nonpositive delay, including `STOP`, or throws a recoverable exception, the loop uses `poll-interval` for that wait and starts a fresh execution the next time it needs that policy.

## 6. Graceful shutdown

[AdaptivePoller.stop(callback)](../src/main/kotlin/io/github/rbleuse/poller/AdaptivePoller.kt) wakes the loop and runs the callback when all tracked tasks finish. A claim admitted before the stop request can finish and its entire result is processed under the same capacity limit.

Configure `spring.lifecycle.timeout-per-shutdown-phase` to allow time for in-flight requests and callbacks. Set client I/O timeouts and use recoverable reservations so another instance can reclaim work after a crash. The poller uses the default `SmartLifecycle` phase (`Int.MAX_VALUE`). Give lifecycle handlers and clients that need to stay open through callbacks a lower phase, such as `0`. Spring starts lower phases first and waits for higher phases to finish stopping before moving to lower phases, up to the phase timeout. Beans in the same phase can stop concurrently.

```mermaid
---
config:
  theme: dark
  themeVariables:
    fontFamily: "Segoe UI, sans-serif"
  sequence:
    mirrorActors: false
    actorMargin: 40
---
sequenceDiagram
    participant S as Spring
    participant A as AdaptivePoller
    participant P as Poller
    participant W as Workers
    participant J as Run completion
    participant H as Handler (lower phase)

    S->>A: stop(callback)
    alt No active run
        A->>S: callback.run() immediately
    else Active run
        A->>P: stop() closes admission and wakes waits
        A->>J: Register callback with invokeOnCompletion
        alt Waiting for claim capacity or a polling delay
            Note over P: Wake the wait and exit the claim loop.
        else A claim was admitted or its batch is being dispatched
            Note over P: Let the claim finish if it is still in progress.
            P->>W: Submit remaining items from the batch as slots open
        end
        Note over P,W: Track actual returns, including callbacks.
        opt Workers still active
            W-->>P: Worker completions release slots
        end
        P-->>J: Last task completes the run
        J-->>S: Run the registered callback
    end
    S->>H: Stop the handler after the poller phase
```

A callback registered after the run has already completed runs immediately. `stop()` without a callback blocks until the run completes. If the shutdown phase times out, Spring can move on to stopping lower phases. During bean destruction, `destroy()` requests cancellation before Spring destroys the handler. Interruption is requested, but blocked I/O may continue. Late processing results skip acknowledgment and the run stays active until all running tasks return. Use bounded client timeouts and recoverable reservations. The [lifecycle unit test](../src/test/kotlin/io/github/rbleuse/poller/AdaptivePollerTest.kt) covers callback draining, forced claim cancellation and restart. The [starter integration tests](../src/test/kotlin/io/github/rbleuse/poller/AdaptivePollerAutoConfigurationTest.kt) cover cancellation when the Spring context closes.

A forced stop cancels the parent job. The first fatal failure is recorded atomically and cancellation is requested before the Spring event is published. A slow listener can delay completion while workers are already stopping. Destruction alone leaves the cause empty. A fresh run clears the internal failure.

In this example, all 100 slots are occupied at `stop()` and the batch has already been dispatched. Workers and their callbacks finish by 19 s, within the illustrated 30 s shutdown phase.

```mermaid
---
config:
  theme: dark
  themeCSS: "* { font-family: 'Segoe UI', sans-serif !important; }"
  xyChart:
    width: 1000
    height: 340
  themeVariables:
    fontFamily: "Segoe UI, sans-serif"
    xyChart:
      backgroundColor: "#181818"
      titleColor: "#ffffff"
      xAxisTitleColor: "#f1f5f9"
      yAxisTitleColor: "#f1f5f9"
      xAxisLabelColor: "#d1d5db"
      yAxisLabelColor: "#d1d5db"
      xAxisLineColor: "#66717e"
      yAxisLineColor: "#66717e"
      xAxisTickColor: "#66717e"
      yAxisTickColor: "#66717e"
      plotColorPalette: "#159650"
---
xychart-beta
    title "Occupied slots after stop()"
    x-axis "Seconds since stop()" [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30]
    y-axis "Occupied slots" 0 --> 100
    line [100, 100, 82, 82, 47, 47, 25, 25, 25, 10, 10, 10, 10, 2, 2, 2, 2, 2, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]
```


## 7. Spring Boot liveness

```mermaid
flowchart TD
    endRun{"Why did the run stop?"}
    expected("Requested stop or destruction")
    failure("Fatal error, unexpected coordinator exit<br/>or submission failure that stops the run")
    enabled{"adaptive-poller.liveness.enabled?"}
    publish("Publish BROKEN with the original cause")
    ready{"Local ApplicationReadyEvent and Boot<br/>overwrote this run's failure with CORRECT?"}
    replay("Publish BROKEN again")
    done("Leave availability unchanged")
    endRun --> expected --> done
    endRun --> failure --> enabled
    enabled -->|Yes| publish --> ready
    enabled -->|No| done
    ready -->|Yes| replay
    ready -->|No| done
```

`AdaptivePoller` uses the application context's event publisher. Publication errors are logged separately. A recoverable error, an idle loop or a saturated worker pool leaves the run alive. The poller never changes readiness or publishes a healthy state. See [probe configuration](#kubernetes-probe) and [the liveness tests without Actuator](../src/test/kotlin/io/github/rbleuse/poller/LivenessTest.kt).

### Kubernetes probe

Spring Boot records `BROKEN` for the entire application, even without Actuator. A hung handler can keep the poller alive, so use bounded I/O timeouts.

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
