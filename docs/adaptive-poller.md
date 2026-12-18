# AdaptivePoller

## 1. Startup

[AdaptivePollerAutoConfiguration](../src/main/kotlin/io/github/rbleuse/poller/configuration/AdaptivePollerAutoConfiguration.kt) creates a poller when the starter is enabled and exactly one Kotlin `PollingHandler` is registered. Each `start()` after the previous job completes creates a fresh loop with all slots free and both backoff sequences reset.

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
    config{"Enabled?"}:::control
    candidates{"How many PollingHandler beans?"}:::control
    skip("Skip poller creation"):::base
    fail("Fail startup"):::failure
    create("<b>adaptivePoller()</b><br/>Bind settings and use the two backoff policies"):::base
    start("<b>start()</b><br/>Create a fresh Poller and launch run()"):::control
    gauge("Register adaptive.poller.in.flight<br/>when Micrometer and a selectable registry are available"):::base

    config -->|"Yes or unset"| candidates
    config -->|"No"| skip
    candidates -->|"None"| skip
    candidates -->|"One"| create
    candidates -->|"Multiple"| fail
    create -->|"Lifecycle start"| start
    create -.-> gauge

    classDef base fill:#232528,stroke:#73849b,stroke-width:2px,color:#fff
    classDef control fill:#1b2433,stroke:#6895d0,stroke-width:2px,color:#fff
    classDef failure fill:#311919,stroke:#ee4040,stroke-width:2px,color:#fff
```

Named beans `adaptivePollerIdleBackOff` and `adaptivePollerErrorBackOff` each replace the corresponding policy built from properties. The poller calls the suspending `claim()`, `process()` and completion callbacks on the Kotlin handler.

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
    slots("<b>awaitClaimCapacity()</b><br/>Wait for a free slot, then for the refill threshold,<br/>timeout or pending signal"):::control
    drain("Exit the claim loop<br/>Wait for active workers"):::base
    claim("<b>claim(free)</b><br/>Use the capacity snapshot<br/>Reset idle backoff if a signal was consumed"):::base
    empty("Reset error backoff<br/>Wait for the next idle delay"):::wait
    dispatch("Reset both backoffs<br/><b>dispatch(items)</b><br/>Take a slot before starting each worker"):::work
    partial("Wait up to poll-interval"):::wait
    retry("Log the error and wait<br/>for the next error delay"):::failure

    slots -->|"Stop requested"| drain
    slots -->|"Consume pending signal, if any"| claim
    claim -->|"Empty batch"| empty
    claim -->|"Nonempty batch"| dispatch
    claim -->|"Recoverable failure"| retry
    dispatch -->|"At least as many items as requested"| slots
    dispatch -->|"Partial batch"| partial
    empty & partial -->|"Timeout, eligible signal or stop()"| slots
    retry -->|"Timeout or stop()"| slots

    classDef base fill:#232528,stroke:#73849b,stroke-width:2px,color:#fff
    classDef control fill:#1b2433,stroke:#6895d0,stroke-width:2px,color:#fff
    classDef work fill:#17271e,stroke:#159650,stroke-width:2px,color:#fff
    classDef wait fill:#2d2115,stroke:#e88b13,stroke-width:2px,color:#fff
    classDef failure fill:#311919,stroke:#ee4040,stroke-width:2px,color:#fff
```

By default the refill threshold is the smaller of 10 and `max-concurrency`. The 100 ms refill window starts when `awaitClaimCapacity()` observes the first free slot below that threshold. At zero capacity the loop waits for a slot or a stop request. A pending signal skips the refill window once a slot is free.

`claim(limit)` should return a stable list of at most `limit` items. If it returns extra items, `dispatch()` waits for slots as needed and submits the entire batch before the loop considers another claim. Workers already running can continue during the next claim or an error delay. Cancellation of the polling job and a `VirtualMachineError` from the claim path propagate out of the loop.

## 3. Local notifications

The application calls [PollingTrigger.trigger()](../src/main/kotlin/io/github/rbleuse/poller/trigger/PollingTrigger.kt) when new work becomes visible. If visibility depends on a transaction, the application calls it after commit.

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
    participant T as PollingTrigger
    participant P as Poller
    participant H as Handler

    P->>P: Snapshot available slots and clear pending
    P->>H: claim(limit)
    loop Signals while claim is in progress
        A->>T: trigger()
        T->>P: Set pending = true
    end
    H-->>P: Claim completes
    opt Empty or partial batch with min-wake-interval enabled
        Note over P: Start the window at the beginning of the pause.<br/>An earlier poll deadline or stop takes precedence.
        A->>T: More signals during the window
        T->>P: Keep pending = true without restarting the timer
    end
    Note over P: After the window, a pending signal ends the pause.<br/>Any error delay runs to its deadline unless stopped.
    P->>P: Wait for capacity, consume pending and reset idle backoff
    P->>H: claim(current free slots)
```

With `min-wake-interval: 0ms` (the default), a signal interrupts an empty or partial wait immediately. With `25ms`, signals at 5 ms and 20 ms into the same pause cause one wake-up at 25 ms. A first signal at 30 ms wakes the poller at 30 ms. A 10 ms polling deadline still fires at 10 ms. Full batches never enter this pause.

Signals coalesce until the next request snapshot. A signal arriving after that snapshot belongs to the following claim. The pending flag stays set while capacity is full or an error delay is active. When the application sends no signal, timeouts still drive polling.

## 4. Processing and callbacks

Each worker holds one slot from before it starts until completion, including its callback. The gauge tracks these occupied slots. Within the same [supervisorScope](../src/main/kotlin/io/github/rbleuse/poller/Poller.kt), sibling workers can keep processing while one fails.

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
    take("Occupy one slot"):::control
    processItem("<b>process(item)</b>"):::work
    success("<b>onProcessSuccess(item)</b>"):::work
    failure("<b>onProcessFailure(item, cause)</b><br/>Application may log the cause"):::failure
    log("Log callback failure"):::failure
    release("<b>invokeOnCompletion</b><br/>Release the slot"):::control

    take --> processItem
    processItem -->|"Success"| success
    processItem -->|"Recoverable failure"| failure
    processItem -.->|"Worker cancelled or VM error"| release
    success & failure -->|"Callback completes"| release
    success & failure -->|"Recoverable callback failure"| log
    success & failure -.->|"Worker cancelled or VM error"| release
    log --> release

    classDef control fill:#1b2433,stroke:#6895d0,stroke-width:2px,color:#fff
    classDef work fill:#17271e,stroke:#159650,stroke-width:2px,color:#fff
    classDef failure fill:#311919,stroke:#ee4040,stroke-width:2px,color:#fff
```

Both callbacks default to no-ops. The application owns retries for individual items, including recovery when a callback fails. The completion hook releases the slot even if cancellation prevents the worker from starting.

## 5. Time between claims

With default settings and no signals, the first six claims in the [virtual-time test](../src/test/kotlin/io/github/rbleuse/poller/PollerTest.kt) return empty batches, the seventh returns one item and the next claims return empty batches again. Each bar shows the interval after the claim on the horizontal axis.

```mermaid
---
config:
  theme: dark
  themeCSS: "* { font-family: 'Segoe UI', sans-serif !important; }"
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

With the default [backoff settings](../src/main/kotlin/io/github/rbleuse/poller/configuration/AdaptivePollerProperties.kt), both idle and error delays double from 1 s to a maximum of 10 s. The sequences advance independently. A nonempty batch or a consumed notification resets the idle sequence. Any successful claim, including an empty one, resets the error sequence. The partial batch in the chart resets idle backoff and waits up to `poll-interval` (1 s by default).

If a custom policy returns a nonpositive delay, including `STOP`, or throws a recoverable exception, the loop uses `poll-interval` for that wait and starts a fresh execution the next time it needs that policy.

## 6. Graceful shutdown

[AdaptivePoller.stop(callback)](../src/main/kotlin/io/github/rbleuse/poller/AdaptivePoller.kt) wakes the loop and runs the callback when the job finishes. A claim admitted before the stop request can finish and its entire result is processed under the same capacity limit.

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

    S->>A: stop(callback)
    A->>P: stop()
    P->>P: Set stopped = true
    alt Waiting for capacity or a delay
        Note over P: Wake the wait and exit the claim loop
    else A claim was already admitted or a batch is being submitted
        P->>W: Submit all remaining items as slots open
    end
    Note over P,W: The supervisorScope waits for workers and their callbacks.
    W-->>P: Worker completions release slots
    P-->>A: Polling job completes
    A-->>S: callback.run()
```

`stop()` without a callback blocks until the job completes. If Spring's shutdown phase times out and the job is still draining, `destroy()` requests cancellation. The [lifecycle unit test](../src/test/kotlin/io/github/rbleuse/poller/AdaptivePollerTest.kt) covers draining through the callback and restarting with fresh state. The [starter integration tests](../src/test/kotlin/io/github/rbleuse/poller/StarterIntegrationTest.kt) cover cancellation when the Spring context closes.
