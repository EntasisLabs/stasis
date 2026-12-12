//! [`SqlExecutor`] wrapper that applies one armed [`SqlFault`] per transaction.
//!
//! Native SQLite consults the same hook from `SqliteSession::with_tx`. Memory
//! has no SQL session; the runner consumes the hook itself and copies the
//! effect. Production sessions leave the hook unset.

use std::sync::Arc;

use stasis::domain::errors::Result;
use stasis::infrastructure::sqlite::{
    SIMULATED_ERROR_BEFORE_COMMIT, SIMULATED_LOST_ACK, SIMULATED_ROLLBACK, SIMULATED_TIMEOUT,
    SqlExecutor, SqlFault, SqlFaultHook, SqlRow, SqlValue, simulated_sql_error,
};

pub struct FaultySqlExecutor {
    inner: Arc<dyn SqlExecutor>,
    faults: Arc<dyn SqlFaultHook>,
}

impl FaultySqlExecutor {
    pub fn new(inner: Arc<dyn SqlExecutor>, faults: Arc<dyn SqlFaultHook>) -> Self {
        Self { inner, faults }
    }
}

impl SqlExecutor for FaultySqlExecutor {
    fn execute(&self, sql: &str, params: &[SqlValue]) -> Result<u64> {
        self.inner.execute(sql, params)
    }

    fn query(&self, sql: &str, params: &[SqlValue]) -> Result<Vec<SqlRow>> {
        self.inner.query(sql, params)
    }

    fn transaction(&self, body: &mut dyn FnMut() -> Result<()>) -> Result<()> {
        match self.faults.next_fault() {
            SqlFault::None | SqlFault::Latency { .. } => self.inner.transaction(body),
            SqlFault::Timeout { .. } => Err(simulated_sql_error(SIMULATED_TIMEOUT)),
            SqlFault::LostAck => {
                self.inner.transaction(body)?;
                Err(simulated_sql_error(SIMULATED_LOST_ACK))
            }
            SqlFault::ErrorBeforeCommit => {
                let mut business_error = None;
                let rolled = self.inner.transaction(&mut || match body() {
                    Ok(()) => Err(simulated_sql_error(SIMULATED_ROLLBACK)),
                    Err(err) => {
                        business_error = Some(err);
                        Err(simulated_sql_error("aborted"))
                    }
                });
                let _ = rolled;
                if let Some(err) = business_error {
                    return Err(err);
                }
                Err(simulated_sql_error(SIMULATED_ERROR_BEFORE_COMMIT))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use stasis::infrastructure::sqlite::session::SqliteSession;
    use stasis::infrastructure::sqlite::{
        RusqliteExecutor, SqlExecutor, SqlFault, SqlFaultHook, SqlValue,
    };
    use stasis::ports::outbound::runtime::clock::Clock;

    use crate::clock::SimClock;
    use crate::faults::SqlFaultControl;

    use super::FaultySqlExecutor;

    fn count_session(session: &SqliteSession) -> i64 {
        session
            .query_opt("SELECT COUNT(*) FROM probe", [], |row| row.get(0))
            .unwrap()
            .unwrap()
    }

    #[test]
    fn session_hook_rolls_back_commits_then_lies_and_times_out() {
        let clock = SimClock::new();
        let control = SqlFaultControl::new(clock.clone());
        let hook: Arc<dyn SqlFaultHook> = control.clone();
        let session = SqliteSession::open(":memory:")
            .unwrap()
            .with_fault_hook(hook);
        session
            .execute(
                "CREATE TABLE probe (id INTEGER PRIMARY KEY, v TEXT NOT NULL)",
                [],
            )
            .unwrap();

        control.arm(SqlFault::LostAck);
        let err = session
            .with_tx(|tx| {
                tx.execute("INSERT INTO probe (id, v) VALUES (1, 'kept')", [])
                    .unwrap();
                Ok(())
            })
            .unwrap_err();
        assert!(err.to_string().contains("lost commit ack"), "{err}");
        assert_eq!(count_session(&session), 1);

        control.arm(SqlFault::ErrorBeforeCommit);
        let err = session
            .with_tx(|tx| {
                tx.execute("INSERT INTO probe (id, v) VALUES (2, 'gone')", [])
                    .unwrap();
                Ok(())
            })
            .unwrap_err();
        assert!(err.to_string().contains("error before commit"), "{err}");
        assert_eq!(count_session(&session), 1);

        let before = clock.now();
        control.arm(SqlFault::Timeout { secs: 4 });
        let err = session.with_tx(|_tx| Ok(())).unwrap_err();
        assert!(err.to_string().contains("timeout"), "{err}");
        assert!(clock.now() > before);
        assert_eq!(count_session(&session), 1);

        let before = clock.now();
        control.arm(SqlFault::Latency { secs: 6 });
        session
            .with_tx(|tx| {
                tx.execute("INSERT INTO probe (id, v) VALUES (3, 'slow')", [])
                    .unwrap();
                Ok(())
            })
            .unwrap();
        assert!(clock.now() > before);
        assert_eq!(count_session(&session), 2);
    }

    #[test]
    fn faulty_executor_matches_the_session_hook() {
        let clock = SimClock::new();
        let control = SqlFaultControl::new(clock.clone());
        let raw: Arc<dyn SqlExecutor> = Arc::new(RusqliteExecutor::open_in_memory().unwrap());
        let exec = FaultySqlExecutor::new(raw, control.clone());
        exec.execute(
            "CREATE TABLE probe (id INTEGER PRIMARY KEY, v TEXT NOT NULL)",
            &[],
        )
        .unwrap();

        control.arm(SqlFault::LostAck);
        let err = exec
            .transaction(&mut || {
                exec.execute(
                    "INSERT INTO probe (id, v) VALUES (?1, ?2)",
                    &[SqlValue::Integer(1), SqlValue::text("kept")],
                )?;
                Ok(())
            })
            .unwrap_err();
        assert!(err.to_string().contains("lost commit ack"), "{err}");

        control.arm(SqlFault::ErrorBeforeCommit);
        let err = exec
            .transaction(&mut || {
                exec.execute(
                    "INSERT INTO probe (id, v) VALUES (?1, ?2)",
                    &[SqlValue::Integer(2), SqlValue::text("gone")],
                )?;
                Ok(())
            })
            .unwrap_err();
        assert!(err.to_string().contains("error before commit"), "{err}");

        let before = clock.now();
        control.arm(SqlFault::Timeout { secs: 3 });
        let err = exec.transaction(&mut || Ok(())).unwrap_err();
        assert!(err.to_string().contains("timeout"), "{err}");
        assert!(clock.now() > before);

        control.arm(SqlFault::Latency { secs: 2 });
        exec.transaction(&mut || {
            exec.execute(
                "INSERT INTO probe (id, v) VALUES (?1, ?2)",
                &[SqlValue::Integer(3), SqlValue::text("slow")],
            )?;
            Ok(())
        })
        .unwrap();

        let rows = exec.query("SELECT id FROM probe ORDER BY id", &[]).unwrap();
        let ids: Vec<i64> = rows.iter().map(|row| row.i64(0).unwrap()).collect();
        assert_eq!(ids, vec![1, 3]);
    }
}
