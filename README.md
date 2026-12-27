# Adaptive Poller Spring Boot Starter

Reserve work in batches and process items in parallel with a synchronous Java or Kotlin handler. The poller sizes each claim to the available capacity and backs off when the queue is empty or a claim fails.

## Install

Requires Spring Boot 4.0+, JDK 17+ and Kotlin 2.2.21+ for Kotlin applications.

To try this checkout, run `./gradlew publishToMavenLocal` with JDK 25. Add the dependency to your application's `build.gradle.kts`.

```kotlin
repositories {
    mavenLocal()
    mavenCentral()
}

dependencies {
    implementation("io.github.rbleuse:adaptive-poller-spring-boot-starter:0.1.0-SNAPSHOT")
}
```

## Quick start

Register one [PollingHandler](src/main/kotlin/io/github/rbleuse/poller/handler/PollingHandler.kt) bean. Spring starts the poller automatically.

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

`claim(limit)` reserves up to `limit` items. Each item holds a slot through `process` and its optional `onProcessSuccess` or `onProcessFailure` callback. [Java handlers](docs/adaptive-poller.md#java-handler) can declare checked exceptions.

To wake an idle poller, inject `PollingTrigger` and call `trigger()` after committing new work.

## Configuration

The defaults allow 100 concurrent items per instance. For example, to cap concurrency at 20 and use virtual threads on JDK 21+, add the following to `application.yaml`.

```yaml
adaptive-poller:
  max-concurrency: 20
spring:
  threads:
    virtual:
      enabled: true
```

An unexpected poller failure marks the application's liveness as `BROKEN` by default. Set `adaptive-poller.liveness.enabled=false` to opt out.

See the [configuration reference](docs/adaptive-poller.md#configuration), [shutdown behavior](docs/adaptive-poller.md#6-graceful-shutdown) and [Kubernetes probe setup](docs/adaptive-poller.md#kubernetes-probe).
