# Scheduling

## Document Metadata

- Document Type: Reference Standard
- Audience: Engineer
- Stability: Stable
- Last Verified: 2026-12-14
- Verified Against:
  - src/application/runtime/typed_job.rs
  - src/application/runtime/recurring_schedule.rs
  - src/domain/runtime/recurring.rs

Due times are read from the runtime clock. `enqueue_job` without a schedule is due immediately.

## Delay and absolute time

Whichever of `delay` or `scheduled_at` you call last is the schedule `send` uses.

```rust
use std::time::Duration;
use serde::{Deserialize, Serialize};
use stasis::prelude::*;

#[derive(Serialize, Deserialize)]
struct SendWelcomeEmail {
    user_id: u64,
}

impl StasisJob for SendWelcomeEmail {
    const NAME: &'static str = "send_welcome_email";
    const VERSION: u32 = 1;
    type Output = ();
}

#[tokio::main]
async fn main() -> Result<()> {
    let stasis = RuntimeSdk::in_memory().await?;
    stasis
        .enqueue_job(SendWelcomeEmail { user_id: 42 })
        .delay(Duration::from_secs(30 * 60))
        .send()
        .await?;
    Ok(())
}
```

`scheduled_at(chrono::Utc::now() + chrono::Duration::minutes(30))` sets an absolute time.

## Recurring

`recurring` upserts a schedule. A second call with the same id replaces the cron expression and keeps the last run. The expression is parsed by the `cron` crate (0.12). It needs **6 or 7 fields, with seconds first**. A 5-field crontab string is rejected.

```text
sec  min  hour  day-of-month  month  day-of-week  year
0    0    9     *             *      Mon-Fri      *
```

The year field is optional, so `0 0 9 * * Mon-Fri` is also accepted. The examples in this book use 7 fields, matching `stasisd`.

```rust
use serde::{Deserialize, Serialize};
use stasis::prelude::*;

#[derive(Serialize, Deserialize)]
struct BuildDailyReport {
    team: String,
}

impl StasisJob for BuildDailyReport {
    const NAME: &'static str = "build_daily_report";
    const VERSION: u32 = 1;
    type Output = ();
}

#[tokio::main]
async fn main() -> Result<()> {
    let stasis = RuntimeSdk::in_memory().await?;
    stasis
        .recurring(
            "daily-report",
            "0 0 9 * * Mon-Fri *",
            BuildDailyReport { team: "ops".into() },
        )
        .timezone("America/Phoenix")
        .await?;
    Ok(())
}
```

The worker materializes due schedules. `register_recurring` still accepts a full `RecurringDefinition` when you need jitter or a disabled row. Field-level rules are in [Recurring jobs](./recurring-jobs.md).
