# Java SDK

Java 17 or newer. Its only dependency is Jackson. It is on Maven Central; with Gradle:

```kotlin
dependencies {
    implementation("io.github.lightkeel:lightkeel-sdk:0.6.0")
}
```

With Maven:

```xml
<dependency>
  <groupId>io.github.lightkeel</groupId>
  <artifactId>lightkeel-sdk</artifactId>
  <version>0.6.0</version>
</dependency>
```

```java
import static io.github.lightkeel.Step.sequence;

Client client = new Client("http://localhost:8080"); // or new Client(url, token)
// With standbys, all addresses: new Client("http://orch-a:8080,http://orch-b:8080")

Worker worker = new Worker(client, "orders")
        .on("load", ctx -> orders.load(ctx.input("orderId")))
        .on("price", ctx -> pricing.price(ctx.result("load", Order.class)))
        .start(); // close() finishes the running tasks

Task task = client.run("orders", Map.of("orderId", "o-123"), sequence("load", "price"));
Price price = task.result("price", Price.class);
```

A complete program is in [`Hello.java`](src/test/java/io/github/lightkeel/Hello.java).
[What all SDKs have in common](../README.md)

## Building it

The SDK builds with Gradle; the wrapper downloads the right version. Tests need a server at `ORCH_URL`
and skip themselves without one.

```sh
./gradlew test
```

## Coming from Temporal

Activities can stay as they are; the workflow class becomes a plan.

| Temporal | Here |
| --- | --- |
| Activity method | A block handler that calls it: `.on("charge", ctx -> payments.charge(...))` |
| Activities called one after another | `sequence("reserve", "charge")` |
| `Async.function` and `Promise.allOf` | `parallel("reserve", "charge")` |
| Task queue | Queue, which also has limits (`configureQueue`) |
| Workflow id | `new TaskOptions().idempotencyKey(id)` |
| `RetryOptions.maximumAttempts` | `block("charge").maxAttempts(5)` |
| `setStartToCloseTimeout` | `block("charge").timeoutMs(10_000)` |
| `setScheduleToCloseTimeout` | `block("charge").maxDurationMs(60_000)`, counted from the first start |
| `ApplicationFailure.newNonRetryableFailure` | `throw new FatalException("...")` |
| `Saga` compensation | `new TaskOptions().onFailure("refund", "release")`; [how it works](../../docs/BLOCKS.md#when-a-task-fails-on_failure) |
| Heartbeat | Automatic |
| `Workflow.sleep(Duration.ofHours(1))` | `ctx.sleep("wait", Duration.ofHours(1))` in the block handler; code before it that must not repeat goes into `ctx.subBlock` |
| Starting a workflow later | `new TaskOptions().delayMs(...)`, or `block("x").delayMs(...)` |
| `Workflow.await(...)` on a signal | `client.signal(taskId, signalId, "approve", payload)`, and `ctx.awaitSignal("approval", "approve", Duration.ofDays(1))` in the block handler; [signals](../../docs/SIGNALS.md) |
| Schedules (cron) | `PUT /v1/schedules/{name}` over HTTP, with catch-up and overlap policies; [schedules](../../docs/SCHEDULES.md) |

Not available yet: child workflows, and choosing the next step from a result. A plan is fixed when it is
submitted. A handler can branch inside one block, or submit another task. Leave workflows that depend
on these in Temporal for now.

Let running workflows finish in Temporal, and send only new ones here.
