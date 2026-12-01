use crate::model::{
    NodeHeartbeat, NodeRegistration, ObservedUnit, TaskId, TaskResult, TaskSpec, UserRole,
};
use serde::{Deserialize, Serialize};

pub const PROTOCOL_VERSION: u32 = 3;

pub fn capabilities() -> Vec<String> {
    [
        "submission_idempotency",
        "external_id",
        "timeouts",
        "task_dependencies",
        "task_reconciliation",
        "cgroup_limits",
        "node_capabilities",
        "retention_clean",
        "cancel_confirmation",
        "node_quarantine",
        "attempt_history",
        "fragmented_cpu_allocation",
        "multi_user",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect()
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Request {
    Hello {
        protocol_version: u32,
        #[serde(default)]
        auth_token: Option<String>,
    },
    Submit {
        #[serde(default)]
        request_id: Option<String>,
        spec: TaskSpec,
    },
    List {
        state: Option<String>,
        #[serde(default)]
        owner: Option<String>,
        #[serde(default)]
        mine: bool,
    },
    Get {
        id: TaskId,
    },
    History {
        id: TaskId,
    },
    ConfirmStopped {
        id: TaskId,
        attempt: u32,
        reason: String,
        retry: bool,
    },
    GetExternal {
        external_id: String,
    },
    Cancel {
        id: TaskId,
    },
    Nodes,
    Clean {
        #[serde(default)]
        older_than_seconds: Option<u64>,
    },
    UserWhoami,
    UserUpdateSelf {
        #[serde(default)]
        email: Option<String>,
        #[serde(default)]
        clear_email: bool,
        #[serde(default)]
        default_mail_events: Option<Vec<String>>,
    },
    UserList,
    UserAdd {
        username: String,
        role: UserRole,
        #[serde(default)]
        email: Option<String>,
        #[serde(default)]
        default_mail_events: Vec<String>,
    },
    UserSetRole {
        username: String,
        role: UserRole,
    },
    UserSetEmail {
        username: String,
        #[serde(default)]
        email: Option<String>,
    },
    UserSetEnabled {
        username: String,
        enabled: bool,
    },
    UserTestMail {
        #[serde(default)]
        recipient: Option<String>,
    },
    Register {
        node: NodeRegistration,
    },
    Reconcile {
        node: String,
        units: Vec<ObservedUnit>,
    },
    Heartbeat {
        heartbeat: NodeHeartbeat,
    },
    Poll {
        node: String,
    },
    Complete {
        result: TaskResult,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
pub enum Response {
    Hello {
        protocol_version: u32,
        capabilities: Vec<String>,
    },
    Ok,
    Task(crate::model::Task),
    Submitted {
        task: crate::model::Task,
        created: bool,
    },
    Tasks(Vec<crate::model::Task>),
    History(crate::model::TaskHistory),
    Nodes(Vec<crate::model::NodeInfo>),
    User(crate::model::UserInfo),
    Users(Vec<crate::model::UserInfo>),
    Assignment(Option<crate::model::TaskAssignment>),
    Heartbeat {
        cancel: Vec<TaskId>,
    },
    Reconciled {
        adopt: Vec<crate::model::Task>,
        stop: Vec<String>,
    },
    Message(String),
    Cleaned {
        removed: usize,
    },
    Error(String),
}
