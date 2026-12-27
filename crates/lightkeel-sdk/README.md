# Lightkeel Rust SDK

Client and worker for [Lightkeel](https://github.com/lightkeel/lightkeel), a task orchestrator: queues, limits, retries
and multi-step workflows, in one Rust server on PostgreSQL.

```sh
cargo add lightkeel-sdk
```

It needs a Tokio runtime and a Lightkeel server; `docker compose -f deploy/docker-compose.yml up` in the
repository starts one.

## A worker

This workflow has two blocks; the second one uses the result of the first. In a clone of the
repository, run it with `cargo run -p lightkeel-sdk --example hello`.

```rust
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use lightkeel_sdk::{
    Client, Handler, HandlerError, Step, SubmitRequest, TaskContext, Worker, WorkerConfig,
};

struct Hello;

impl Handler for Hello {
    async fn handle(&self, ctx: TaskContext) -> Result<Value, HandlerError> {
        match ctx.block.as_deref() {
            Some("load") => Ok(json!({ "name": ctx.task_payload["name"] })),
            Some("greet") => {
                let name = ctx.results["load"]["name"].as_str().unwrap_or("nobody");
                Ok(json!(format!("Hello, {name}!")))
            }
            other => Err(HandlerError::fatal(format!("unknown block {other:?}"))),
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("ORCH_URL").unwrap_or("http://localhost:8080".into());
    let client = Client::from_env(url)?; // sends API_TOKEN if it is set

    let worker = Worker::new(client.clone(), WorkerConfig::new("greetings"));
    tokio::spawn(worker.run(Arc::new(Hello), std::future::pending()));

    let request = SubmitRequest {
        queue: "greetings".into(),
        payload: json!({ "name": "Ada" }),
        // Tasks with the same key run one at a time, in arrival order.
        concurrency_key: Some("customer-42".into()),
        plan: Some(Step::sequence([Step::block("load"), Step::block("greet")])),
        ..SubmitRequest::default()
    };
    let task = client
        .submit_and_wait(&request, Duration::from_secs(10))
        .await?;
    println!("{:?}: {:?}", task.state, task.blocks);
    Ok(())
}
```

`Client::from_env(url)` sends `API_TOKEN` if it is set; `Client::new(url)?.with_token(token)?` takes one
directly. With standbys, give all addresses separated by commas
(`http://orch-a:8080,http://orch-b:8080`), and the client follows the leader.

## Child tasks

When a handler only learns at run time how much work there is, it starts child tasks and waits for them.
The worker is free while they run; the handler runs again when they are done, and its `spawn` then
creates nothing twice. Cancelling the parent cancels its children.

```rust
async fn handle(&self, mut ctx: TaskContext) -> Result<Value, HandlerError> {
    let rows: Vec<Value> = serde_json::from_value(ctx.payload["rows"].clone()).unwrap_or_default();
    let children = rows
        .into_iter()
        .map(|row| SubmitRequest { queue: "rows".into(), payload: row, ..SubmitRequest::default() })
        .collect();
    ctx.spawn("rows", children).await?;
    let group = ctx.await_all("rows").await?; // also await_any, await_at_least(n)
    Ok(json!({ "succeeded": group.succeeded, "failed": group.failed }))
}
```

`GET /v1/tasks/{id}/children?group=rows` lists them. Details: [child tasks](https://github.com/lightkeel/lightkeel/blob/main/docs/BLOCKS.md#child-tasks-dynamic-fan-out).

## Rate limits

A queue whose resource is in `per_call` mode is limited only where the handler asks, right before each call:

```rust
ctx.acquire("stripe").await?;
```

The task keeps its worker slot while it waits. See [rate limits](https://github.com/lightkeel/lightkeel/blob/main/docs/RATE_LIMITS.md).

## More

- [Sub-blocks, timers and plans](https://github.com/lightkeel/lightkeel/blob/main/docs/BLOCKS.md)
- [Retry policies](https://github.com/lightkeel/lightkeel/blob/main/docs/RETRY_POLICY.md)
- [How Lightkeel works](https://github.com/lightkeel/lightkeel/blob/main/docs/CONCEPTS.md): guarantees, leases and idempotency keys
- [The other SDKs](https://github.com/lightkeel/lightkeel/blob/main/sdks/README.md): Java, Python and Go

Licensed under either of MIT or Apache-2.0, at your option.
