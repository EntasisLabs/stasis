/// Placeholder for phase 2. The script can already emit [`crate::script::Op::Fault`].
/// The runner ignores it. A later `FaultySqlExecutor`, crash/restart, or lossy
/// publisher fills this in without changing the scheduler.
#[derive(Clone, Debug, Default)]
pub struct FaultPlan {
    pub sql_error_before_body: bool,
    pub sql_rollback_in_body: bool,
    pub lost_commit_ack: bool,
    pub drop_publish: bool,
    pub crash_after_lease: bool,
}
