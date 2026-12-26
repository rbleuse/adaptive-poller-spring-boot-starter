# AdaptivePoller

## 1. Startup

[AdaptivePollerAutoConfiguration](../src/main/kotlin/io/github/rbleuse/poller/configuration/AdaptivePollerAutoConfiguration.kt) creates one poller per enabled context with exactly one local `PollingHandler`. A child context that only inherits a handler does not create another poller. The handler can inject `PollingTrigger` and `PollingStatus` through a separate `PollerControl` bean. The starter registers the handler as a lifecycle dependency and resolves it by name on each new run. A prototype handler gets a fresh instance on restart. Each run starts with all slots free and both backoff sequences reset.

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
    start("▶ Resolve the handler, create a fresh Poller<br/>and launch run()"):::base

    config -->|"Yes"| handlers
    config -->|"No"| skip
    handlers -->|"None"| skip
    handlers -->|"Multiple"| fail
    handlers -->|"One"| create
    create --> metrics
    metrics -->|"Yes"| gauge
    metrics -->|"No"| ready
    gauge --> ready
    ready --> start

    classDef base fill:#232528,stroke:#73849b,stroke-width:2px,color:#fff
    classDef control fill:#1b2433,stroke:#6895d0,stroke-width:2px,color:#fff
    classDef failure fill:#311919,stroke:#ee4040,stroke-width:2px,color:#fff
```

Named beans `adaptivePollerIdleBackOff` and `adaptivePollerErrorBackOff` each replace the corresponding policy built from properties in the same context. The poller calls the suspending `claim()`, `process()` and completion callbacks on the Kotlin handler.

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
    snapshot("Snapshot free slots and consume any pending signal"):::control
    drain("Exit the claim loop<br/>Wait for active workers"):::base
    claim("<b>pollOnce(limit)</b><br/>Call handler.claim(limit)"):::base
    reset("Reset error backoff after a successful claim"):::base
    empty("⏱ <b>pause(idle.next())</b>"):::wait
    dispatch("⚙ Reset idle backoff<br/><b>dispatch(items)</b><br/>Wait for a slot before launching each worker"):::work
    partial("⏱ <b>pause(poll-interval)</b>"):::wait
    retry("Log the failure and wait<br/>for the next error delay"):::failure
    fatal("Publish the first fatal error<br/>Cancel the run and its workers"):::failure

    slots --> snapshot
    snapshot -->|"Stopped"| drain
    snapshot -->|"Running. A consumed signal resets idle backoff."| claim
    claim -->|"Returned a batch"| reset
    claim -->|"Recoverable failure"| retry
    reset -->|"Empty"| empty
    reset -->|"Nonempty"| dispatch
    dispatch -->|"Batch size at least the requested limit"| slots
    dispatch -->|"Batch size below the requested limit"| partial
    dispatch -->|"Recoverable failure"| retry
    empty & partial -->|"Timeout, eligible signal or stop()"| slots
    retry -->|"Timeout or stop()"| slots
    claim & dispatch & empty & retry -.->|"Fatal error in the failure, a cause or a suppressed exception"| fatal

    classDef base fill:#232528,stroke:#73849b,stroke-width:2px,color:#fff
    classDef control fill:#1b2433,stroke:#6895d0,stroke-width:2px,color:#fff
    classDef work fill:#17271e,stroke:#159650,stroke-width:2px,color:#fff
    classDef wait fill:#2d2115,stroke:#e88b13,stroke-width:2px,color:#fff
    classDef failure fill:#311919,stroke:#ee4040,stroke-width:2px,color:#fff
```

By default the refill threshold is the smaller of 10 and `max-concurrency`. The 100 ms refill window starts when `awaitClaimCapacity()` observes the first free slot below that threshold. At zero capacity the loop waits for a slot or a stop request. A signal stays pending through the refill wait. Setting `refill-max-wait` to zero skips the window.

`claim(limit)` should return a stable list of at most `limit` items. If it returns extra items, `dispatch()` waits for slots as needed and submits the entire batch before the loop considers another claim. Workers already launched can continue during the next claim or an error delay, including after a recoverable dispatch failure. A `VirtualMachineError` or `LinkageError` ends the run, including when a custom backoff throws it or when it appears as a cause or suppressed exception. The poller publishes the failure before it waits for cancelled workers to finish.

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
    else Recoverable claim or dispatch failure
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

Each worker holds one slot from before it starts until completion, including its callback. The gauge tracks these occupied slots. The [polling scope](../src/main/kotlin/io/github/rbleuse/poller/Poller.kt) owns every worker. Workers handle recoverable errors locally, so other workers continue. A fatal error in processing or a callback cancels the polling scope and its other workers.

The worker runs `process` and each callback in separate `coroutineScope` blocks. It waits for the children of `process` before choosing the callback. While the worker is active, a recoverable processing failure leads to `onProcessFailure`. A recoverable failure in a callback is logged. If a child throws a fatal error during cleanup after a recoverable failure, the fatal error takes precedence and the run stops. Work launched in an unrelated scope is outside these guarantees.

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
    take("Occupy one slot and launch a worker"):::control
    processItem("⚙ <b>process(item)</b>"):::work
    success("<b>onProcessSuccess(item)</b>"):::work
    failure("<b>onProcessFailure(item, cause)</b>"):::failure
    log("Log callback failure"):::failure
    fatal("Publish the first fatal error<br/>Cancel the run and its workers"):::failure
    release("<b>invokeOnCompletion</b><br/>Release the slot"):::control

    take --> processItem
    take -.->|"Cancelled before the worker starts"| release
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

Both callbacks default to no-ops. The application owns retries for individual items, including recovery when a callback fails and delaying retries when an item would otherwise be immediately claimable again. The completion hook releases the slot even if cancellation prevents the worker from starting. Persistent reservations must support recovery after forced cancellation or a crash.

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

If a custom policy returns a nonpositive delay, including `STOP`, or throws a recoverable exception, the loop uses `poll-interval` for that wait and starts a fresh execution the next time it needs that policy.

## 6. Graceful shutdown

[AdaptivePoller.stop(callback)](../src/main/kotlin/io/github/rbleuse/poller/AdaptivePoller.kt) wakes the loop and runs the callback when the job finishes. A claim admitted before the stop request can finish and its entire result is processed under the same capacity limit.

The poller uses the default `SmartLifecycle` phase (`Int.MAX_VALUE`). Give lifecycle handlers and clients that need to stay open through callbacks a lower phase, such as `0`. Spring starts lower phases first and waits for higher phases to finish stopping before moving to lower phases, up to the phase timeout. Beans in the same phase can stop concurrently.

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
    participant J as Polling job
    participant H as Handler (lower phase)

    S->>A: stop(callback)
    alt No polling job
        A->>S: callback.run() immediately
    else Polling job exists
        A->>P: stop() sets stopped = true
        A->>J: Register callback with invokeOnCompletion
        alt Waiting for claim capacity or a polling delay
            Note over P: Wake the wait and exit the claim loop.
        else A claim was admitted or its batch is being dispatched
            Note over P: Let the claim finish if it is still in progress.
            P->>W: Submit remaining items from the batch as slots open
        end
        Note over P,W: ⏱ coroutineScope waits for workers and their callbacks.
        opt Workers still active
            W-->>P: Worker completions release slots
        end
        P-->>J: run() returns after draining
        J-->>S: Run the registered callback
    end
    S->>H: Stop the handler after the poller phase
```

A callback registered after the job has already completed runs immediately. `stop()` without a callback blocks until the job completes. If the shutdown phase times out, Spring can move on to stopping lower phases. During bean destruction, `destroy()` requests cancellation before Spring destroys the handler. This does not interrupt blocking I/O. Use bounded client timeouts and recoverable reservations. The [lifecycle unit test](../src/test/kotlin/io/github/rbleuse/poller/AdaptivePollerTest.kt) covers callback draining, forced claim cancellation and restart. The [starter integration tests](../src/test/kotlin/io/github/rbleuse/poller/AdaptivePollerAutoConfigurationTest.kt) cover cancellation when the Spring context closes.

[PollingStatus.failure](../src/main/kotlin/io/github/rbleuse/poller/status/PollingStatus.kt) exposes the first fatal cause reported by the run. The loop and workers can report errors while other workers are still cancelling. An error that surfaces only when the polling scope exits is recorded at that point. Starting a fresh run clears the status. Graceful shutdown and forced cancellation alone leave it clear.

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
