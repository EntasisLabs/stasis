#![no_main]

use std::str::FromStr;

use chrono::{TimeZone, Utc};
use cron::Schedule;
use libfuzzer_sys::fuzz_target;
use stasis::domain::runtime::recurring::RecurringDefinition;

fuzz_target!(|data: &[u8]| {
    let Ok(expr) = std::str::from_utf8(data) else {
        return;
    };
    let _ = Schedule::from_str(expr);
    let now = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    let definition = RecurringDefinition {
        id: "fuzz".into(),
        queue: "default".into(),
        job_type: "work".into(),
        payload_template_ref: "{}".into(),
        cron_expr: expr.into(),
        timezone: "UTC".into(),
        jitter_seconds: 0,
        enabled: true,
        max_attempts: 1,
        next_run_at: now,
        last_run_at: None,
        lease_owner: None,
        lease_expires_at: None,
    };
    let _ = definition.compute_next_run_at(now);
});
