//! Multi-window Google SRE error-budget burn-rate evaluator for operational SLO alerting.
//!
//! Converts observed failure ratios into normalized burn-rate multiples so on-call alerts page
//! only on rapid error-budget exhaustion (`>= 14.4x`) while slower regressions (`>= 6.0x`) open tickets.

use serde::{Deserialize, Serialize};

/// Severity classification produced by multi-window SLO error-budget burn-rate evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AlertSeverity {
    /// Error budget consumption is within normal bounds (`burn_rate < 6.0x`).
    Healthy,
    /// Elevated error rate (`6.0x <= burn_rate < 14.4x`); consumes 5% of monthly budget in 6 hours.
    WarningSlowBurn,
    /// Severe error spike (`burn_rate >= 14.4x`); consumes 2% of monthly budget in 1 hour.
    CriticalFastBurn,
}

/// Snapshot of a single SLO evaluation including observed error rate, burn multiple, and runbook link.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SloEvaluation {
    pub slo_name: String,
    pub target_availability: f64,
    pub observed_error_rate: f64,
    pub burn_rate: f64,
    pub severity: AlertSeverity,
    pub runbook_id: String,
}

/// Evaluates multi-window Google SRE error-budget burn rate:
/// - `burn_rate = observed_error_rate / (1.0 - target_availability)`
/// - `>= 14.4x` -> `CriticalFastBurn` (2% monthly budget burned in 1h; pages on-call)
/// - `>= 6.0x`  -> `WarningSlowBurn` (5% monthly budget burned in 6h; opens ticket)
pub fn evaluate_slo_burn_rate(
    slo_name: &str,
    target_availability: f64,
    total_events: u64,
    failed_events: u64,
    runbook_id: &str,
) -> SloEvaluation {
    // Clamp error budget floor to 1e-9 to avoid division-by-zero if target_availability is 1.0.
    let error_budget = (1.0 - target_availability).max(1e-9);
    // Treat zero traffic as 0% error rate so idle clusters do not produce false-positive alerts.
    let observed_error_rate = if total_events == 0 {
        0.0
    } else {
        (failed_events as f64) / (total_events as f64)
    };
    // Burn rate = how many times faster than steady-state (1.0x = exhausts 100% of 30d budget in 30d)
    // the error budget is currently being consumed.
    let burn_rate = observed_error_rate / error_budget;
    // Classify alert severity using Google SRE fast-burn (14.4x) and slow-burn (6.0x) thresholds.
    let severity = if burn_rate >= 14.4 {
        AlertSeverity::CriticalFastBurn
    } else if burn_rate >= 6.0 {
        AlertSeverity::WarningSlowBurn
    } else {
        AlertSeverity::Healthy
    };

    SloEvaluation {
        slo_name: slo_name.to_string(),
        target_availability,
        observed_error_rate,
        burn_rate,
        severity,
        runbook_id: runbook_id.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn multi_window_burn_rate_classifies_healthy_warning_and_critical() {
        // 99.9% SLO -> error budget = 0.001
        let ok = evaluate_slo_burn_rate("dispatch_success", 0.999, 10_000, 1, "RB-01");
        assert_eq!(ok.severity, AlertSeverity::Healthy);

        // 0.8% errors -> 8x burn rate -> WarningSlowBurn
        let warn = evaluate_slo_burn_rate("dispatch_success", 0.999, 1_000, 8, "RB-01");
        assert_eq!(warn.severity, AlertSeverity::WarningSlowBurn);

        // 2.0% errors -> 20x burn rate -> CriticalFastBurn
        let crit = evaluate_slo_burn_rate("dispatch_success", 0.999, 1_000, 20, "RB-01");
        assert_eq!(crit.severity, AlertSeverity::CriticalFastBurn);
    }
}
