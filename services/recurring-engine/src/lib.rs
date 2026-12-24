//! Recurring Engine library: cron/interval expression parsing, misfire & overlap policies,
//! deterministic UUIDv5 child-job projection, baton handling, and stalled-schedule reconciliation.

pub mod cancel_schedule;
pub mod cancel_schedule_rpc;
pub mod create_schedule;
pub mod create_schedule_rpc;
pub mod handle_baton;
pub mod handle_baton_rpc;
pub mod list_schedules;
pub mod list_schedules_rpc;
pub mod pause_schedule;
pub mod pause_schedule_rpc;
pub mod project_occurrences;
pub mod proto_conv;
pub mod reconcile_stalled_schedules;
pub mod recurring_engine;
pub mod resume_schedule;
pub mod resume_schedule_rpc;
pub mod schedule_persistence;
pub mod schedule_spec;

/// Backwards-compatible re-export for callers importing `recurring_engine::engine::*`.
pub mod engine {
    pub use crate::recurring_engine::*;
}
