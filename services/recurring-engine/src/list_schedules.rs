//! Lists all recurring schedules currently tracked by `RecurringEngine`.

use crate::engine::{RecurringEngine, RecurringSchedule};

impl RecurringEngine {
    /// Returns a snapshot of all registered recurring schedules.
    pub fn list_schedules(&self) -> Vec<RecurringSchedule> {
        self.schedules.iter().map(|e| e.value().clone()).collect()
    }
}
