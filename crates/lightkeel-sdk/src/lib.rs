//! Rust SDK for Lightkeel, the task orchestrator.
//!
//! - [`Client`] submits tasks, waits for results, cancels and configures queues.
//! - [`Worker`] pulls tasks for a queue and runs a [`Handler`] on each, with
//!   heartbeats, credits-based flow control and trace propagation.
//! - A task can be a plan of blocks ([`Step`]): blocks run in sequence or in parallel,
//!   each as its own execution. Inside an execution, [`TaskContext::sub_block`] records
//!   checkpoints, so a retried execution resumes after the last completed sub-block.
//! - A handler can also spawn child tasks at run time ([`TaskContext::spawn`]) and wait for
//!   them ([`TaskContext::await_all`]), without holding a worker while they run.
//! - A handler can wait for a signal sent to its task ([`Client::signal`],
//!   [`TaskContext::await_signal`]), again without holding a worker.
//! - A call to an outside system is recorded before it is made ([`TaskContext::effect`]),
//!   so that a retry never makes a call that may already have gone out.
//!
//! Trace context of the current `tracing` span is sent as a W3C `traceparent`, so a trace
//! runs from the submitting service through the orchestrator into the handler.

mod client;
mod effect;
mod propagation;
mod worker;

pub use client::{Client, ClientError};
pub use effect::{Decided, EffectCall, EffectResult};
pub use lightkeel_core::{
    BlockSpec, BlockState, BlockView, BreakerConfig, Checkpoint, ChildGroup, ChildrenPage,
    CircuitState, EffectRecord, EffectState, EffectiveRetry, FailedBlock, Failure, Join,
    LeasedTask, LimitMode, NodeStatus, OnFailure, Outcome, ParallelSpec, ParentClose, QueueConfig,
    QueueStats, RateLimit, ResourceConfig, ResourceView, RetryPolicy, Signal, SignalAck,
    SignalRequest, SpawnedBy, Step, SubmitRequest, TaskFilter, TaskId, TaskPage, TaskState,
    TaskSummary, TaskView,
};
pub use worker::{Handler, HandlerError, Permit, TaskContext, Worker, WorkerConfig};
