pub mod scheduler;
pub mod supervisor;

pub use scheduler::{ScheduledTask, TaskKind, execute_shell_task_guarded, sign_task, verify_task};
pub use supervisor::{
    JobRecord, JobStatus, ProcError, ProcessSupervisor, RunResult, filter_subprocess_env,
};

pub fn ready() -> bool {
    true
}
