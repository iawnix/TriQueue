use serde::{Deserialize, Serialize};

pub type TaskId = i64;

pub const VALID_MAIL_EVENTS: [&str; 4] = ["begin", "end", "fail", "cancel"];

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum UserRole {
    Admin,
    User,
}

impl UserRole {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Admin => "admin",
            Self::User => "user",
        }
    }
}

impl std::fmt::Display for UserRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for UserRole {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "admin" => Ok(Self::Admin),
            "user" => Ok(Self::User),
            other => crate::api_bail!(
                invalid_request,
                "invalid role {other:?}; expected 'admin' or 'user'"
            ),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UserInfo {
    pub username: String,
    pub role: UserRole,
    #[serde(default)]
    pub email: Option<String>,
    #[serde(default)]
    pub default_mail_events: Vec<String>,
    pub enabled: bool,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Notification {
    pub id: i64,
    pub dedup_key: String,
    pub task_id: Option<TaskId>,
    pub node_name: Option<String>,
    pub event_kind: String,
    pub recipient: String,
    pub subject: String,
    pub body: String,
    pub status: String,
    pub attempts: u32,
    pub next_retry_at: u64,
    pub last_error: Option<String>,
    pub created_at: String,
    pub sent_at: Option<String>,
}

pub fn parse_mail_events(input: &str) -> anyhow::Result<Vec<String>> {
    let mut selected = std::collections::BTreeSet::new();
    let trimmed = input.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("none") {
        return Ok(Vec::new());
    }
    for part in trimmed.split(',') {
        let token = part.trim().to_ascii_lowercase();
        if token.is_empty() {
            continue;
        }
        match token.as_str() {
            "none" => {
                crate::api_ensure!(
                    selected.is_empty(),
                    invalid_request,
                    "'none' cannot be combined with other mail events"
                );
                return Ok(Vec::new());
            }
            "all" => {
                for event in VALID_MAIL_EVENTS {
                    selected.insert(event);
                }
            }
            "begin" => {
                selected.insert("begin");
            }
            "end" => {
                selected.insert("end");
            }
            "fail" => {
                selected.insert("fail");
            }
            "cancel" => {
                selected.insert("cancel");
            }
            other => crate::api_bail!(
                invalid_request,
                "invalid mail event {other:?}; expected none, all, or a comma-separated list of begin,end,fail,cancel"
            ),
        }
    }
    Ok(VALID_MAIL_EVENTS
        .into_iter()
        .filter(|event| selected.contains(event))
        .map(str::to_owned)
        .collect())
}

pub fn normalize_mail_events(events: &[String]) -> anyhow::Result<Vec<String>> {
    if events.is_empty() {
        return Ok(Vec::new());
    }
    parse_mail_events(&events.join(","))
}

pub fn format_mail_events(events: &[String]) -> String {
    if events.is_empty() {
        "none".into()
    } else {
        events.join(",")
    }
}

pub fn validate_username(username: &str) -> anyhow::Result<()> {
    let trimmed = username.trim();
    crate::api_ensure!(
        !trimmed.is_empty() && trimmed == username,
        invalid_request,
        "username must not be empty or contain leading/trailing whitespace"
    );
    crate::api_ensure!(trimmed.len() <= 64, invalid_request, "username is too long");
    crate::api_ensure!(
        trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.')),
        invalid_request,
        "username contains invalid characters"
    );
    crate::api_ensure!(
        trimmed != "root",
        invalid_request,
        "root cannot be registered as a task user"
    );
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TaskState {
    Wait,
    Run,
    Unknown,
    Done,
    Fail,
    Cancel,
    Lost,
    Blocked,
    #[serde(rename = "timed_out")]
    TimedOut,
}

impl TaskState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Wait => "wait",
            Self::Run => "run",
            Self::Unknown => "unknown",
            Self::Done => "done",
            Self::Fail => "fail",
            Self::Cancel => "cancel",
            Self::Lost => "lost",
            Self::Blocked => "blocked",
            Self::TimedOut => "timed_out",
        }
    }
}

impl std::fmt::Display for TaskState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskSpec {
    pub name: String,
    pub command: Vec<String>,
    #[serde(default)]
    pub external_id: Option<String>,
    #[serde(default)]
    pub timeout_seconds: Option<u64>,
    pub requested_cpu: u32,
    pub requested_mem_bytes: u64,
    #[serde(default)]
    pub requested_gpus: u32,
    #[serde(default)]
    pub scratch_cwd: bool,
    pub requested_node: Option<String>,
    pub cwd: Option<String>,
    pub env: Vec<(String, String)>,
    #[serde(default)]
    pub output_path: Option<String>,
    #[serde(default)]
    pub error_path: Option<String>,
    #[serde(default)]
    pub depends_on: Vec<TaskId>,
    #[serde(default = "default_max_attempts")]
    pub max_attempts: u32,
    /// None = inherit user default_mail_events; Some([]) = explicitly none; Some([...]) = explicit events.
    #[serde(default)]
    pub mail_events: Option<Vec<String>>,
}

fn default_max_attempts() -> u32 {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Task {
    pub id: TaskId,
    #[serde(default)]
    pub owner: Option<String>,
    pub spec: TaskSpec,
    pub state: TaskState,
    pub node: Option<String>,
    pub assigned_cpus: Option<String>,
    #[serde(default)]
    pub assigned_gpus: Option<String>,
    pub created_at: String,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub exit_code: Option<i32>,
    pub stdout_path: String,
    pub stderr_path: String,
    pub error: Option<String>,
    #[serde(default)]
    pub external_id: Option<String>,
    #[serde(default)]
    pub attempt: u32,
    #[serde(default)]
    pub lease_id: Option<String>,
    #[serde(default)]
    pub lease_expires_at: Option<String>,
    /// A running cancellation is only terminal after the node reports that
    /// its process was stopped. Lease expiry deliberately leaves this false.
    #[serde(default)]
    pub cancel_confirmed: bool,
    /// Execution may still exist; retain its allocation until reconciled or stopped.
    #[serde(default)]
    pub recovery_pending: bool,
    /// node_completion, cancelled_before_start, or operator_confirmed_stopped.
    /// Legacy records may contain lease_expired.
    /// None means no completion reason was recorded (including legacy data).
    #[serde(default)]
    pub completion_reason: Option<String>,
}

impl Task {
    /// Allocations are owned by attempts, not by historical CPU/GPU fields.
    /// Expiry is processed by the store, never inferred from wall time here.
    pub fn reserves_resources(&self) -> bool {
        matches!(
            self.state,
            TaskState::Run | TaskState::Unknown | TaskState::Cancel
        ) && self.lease_id.is_some()
            && self.finished_at.is_none()
    }

    /// Non-admin viewers see only scheduling metadata (name, owner, state, resources,
    /// timing) for other users' tasks. Command lines, environment, paths, and lease
    /// tokens often contain secrets or are capabilities, so they are withheld.
    pub fn redacted_for_viewer(&self, viewer: Option<&str>, is_admin: bool) -> Self {
        if is_admin || (viewer.is_some() && self.owner.as_deref() == viewer) {
            return self.clone();
        }
        const HIDDEN: &str = "<hidden>";
        let mut copy = self.clone();
        copy.spec.env.clear();
        copy.spec.command = vec![HIDDEN.to_owned()];
        copy.spec.cwd = None;
        copy.spec.output_path = None;
        copy.spec.error_path = None;
        copy.spec.external_id = None;
        copy.external_id = None;
        copy.stdout_path = HIDDEN.to_owned();
        copy.stderr_path = HIDDEN.to_owned();
        if copy.error.is_some() {
            copy.error = Some(HIDDEN.to_owned());
        }
        copy.lease_id = None;
        copy.lease_expires_at = None;
        copy
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeInfo {
    pub name: String,
    pub address: String,
    pub cpu_total: u32,
    pub memory_bytes: u64,
    #[serde(default)]
    pub gpu_total: u32,
    pub scratch: String,
    pub online: bool,
    #[serde(default)]
    pub quarantined: bool,
    pub last_seen: String,
    pub cpu_used: u32,
    pub memory_used: u64,
    #[serde(default)]
    pub gpu_used: u32,
    pub running_tasks: Vec<TaskId>,
    #[serde(default)]
    pub capabilities: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunningTask {
    pub id: TaskId,
    #[serde(default)]
    pub lease_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeRegistration {
    pub name: String,
    pub address: String,
    pub cpu_total: u32,
    pub memory_bytes: u64,
    #[serde(default)]
    pub gpu_total: u32,
    pub scratch: String,
    #[serde(default)]
    pub gpu_devices: Vec<String>,
    #[serde(default)]
    pub capabilities: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObservedUnit {
    pub unit: String,
    pub task_id: TaskId,
    pub attempt: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeHeartbeat {
    pub name: String,
    pub running_tasks: Vec<RunningTask>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskAssignment {
    pub task: Task,
    pub cpus: String,
    pub gpus: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskResult {
    pub id: TaskId,
    #[serde(default)]
    pub node: Option<String>,
    pub state: TaskState,
    pub exit_code: Option<i32>,
    pub error: Option<String>,
    #[serde(default)]
    pub attempt: u32,
    #[serde(default)]
    pub lease_id: Option<String>,
}

/// Durable snapshots of executions and their transitions. Earlier attempts are
/// retained even when the current task is requeued.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskHistory {
    pub attempts: Vec<Task>,
    pub events: Vec<TaskEvent>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskEvent {
    pub id: i64,
    pub task_id: TaskId,
    pub attempt: u32,
    pub at: String,
    pub kind: String,
    pub from_state: Option<String>,
    pub to_state: String,
    pub detail: Option<String>,
}
