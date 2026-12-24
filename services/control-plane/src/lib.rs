//! Control Plane library: unified operational service layer, decoupled read-path lifecycle & DLQ
//! store, and Google SRE multi-window SLO error-budget burn-rate evaluator.

pub mod service;
pub mod slo;
pub mod store;
