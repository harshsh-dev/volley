//! Core domain of Lightkeel, the task orchestrator: task model and scheduler state machine.
//! No I/O and no async runtime, so it can be tested deterministically.

pub mod circuit;
pub mod effect;
pub mod error;
pub mod model;
mod packed;
pub mod plan;
pub mod ratelimit;
pub mod schedule;
pub mod scheduler;
pub mod signal;
mod validate;

pub use circuit::{BreakerConfig, CircuitState};
pub use effect::{
    EffectAwaitAck, EffectBegun, EffectOutcome, EffectRecord, EffectState, EffectStats,
    ReconcileRequest, Verdict,
};
pub use error::Error;
pub use model::*;
pub use plan::{BlockSpec, BlockState, Join, NodeStatus, OnFailure, ParallelSpec, Step};
pub use ratelimit::{LimitMode, MAX_IN_FLIGHT, RateLimit, ResourceConfig};
pub use schedule::{CatchUp, Overlap, Schedule, ScheduleConfig, ScheduleView};
pub use scheduler::downstream::{CircuitView, Grant, ResourceView};
pub use scheduler::{CheckpointAck, Event, HeartbeatAck, RunRef, Scheduler, child_id_of};
pub use signal::{
    AwaitSignalAck, AwaitSignalRequest, Inbox, MAX_SIGNAL_ID_LEN, MAX_SIGNALS, Signal, SignalAck,
    SignalRequest, SignalWait, TaskSignals,
};
pub use validate::label_name;

#[cfg(test)]
mod dead_letter_tests;
#[cfg(test)]
mod deadline_tests;
#[cfg(test)]
mod downstream_tests;
#[cfg(test)]
mod effect_tests;
#[cfg(test)]
mod fanout_tests;
#[cfg(test)]
mod graph_tests;
#[cfg(test)]
mod label_tests;
#[cfg(test)]
mod paging_tests;
#[cfg(test)]
mod property_tests;
#[cfg(test)]
mod queue_control_tests;
#[cfg(test)]
mod rate_tests;
#[cfg(test)]
mod reconcile_tests;
#[cfg(test)]
mod retry_policy_tests;
#[cfg(test)]
mod schedule_tests;
#[cfg(test)]
mod signal_tests;
#[cfg(test)]
mod stopping_tests;
#[cfg(test)]
mod tests;
