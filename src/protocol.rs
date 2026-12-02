use crate::model::{
    NodeHeartbeat, NodeRegistration, ObservedUnit, TaskId, TaskResult, TaskSpec, UserRole,
};
use serde::{Deserialize, Serialize};

pub const PROTOCOL_VERSION: u32 = 4;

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
        "structured_errors",
        "server_side_list_filter",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect()
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    NotFound,
    PermissionDenied,
    InvalidRequest,
    Conflict,
    RequestIdReused,
    ExternalIdConflict,
    Unavailable,
    Internal,
}

impl ErrorCode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::NotFound => "not_found",
            Self::PermissionDenied => "permission_denied",
            Self::InvalidRequest => "invalid_request",
            Self::Conflict => "conflict",
            Self::RequestIdReused => "request_id_reused",
            Self::ExternalIdConflict => "external_id_conflict",
            Self::Unavailable => "unavailable",
            Self::Internal => "internal",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ApiError {
    pub code: ErrorCode,
    pub message: String,
    pub retryable: bool,
}

impl ApiError {
    pub fn new(code: ErrorCode, message: impl Into<String>, retryable: bool) -> Self {
        Self {
            code,
            message: message.into(),
            retryable,
        }
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::NotFound, message, false)
    }

    pub fn permission_denied(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::PermissionDenied, message, false)
    }

    pub fn invalid_request(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidRequest, message, false)
    }

    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Conflict, message, false)
    }

    pub fn unavailable(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Unavailable, message, true)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, message, true)
    }

    pub fn request_id_reused(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::RequestIdReused, message, false)
    }

    pub fn external_id_conflict(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::ExternalIdConflict, message, false)
    }
}

/// Return early with a typed [`ApiError`] (wrapped in `anyhow::Error`) built by the named
/// constructor, e.g. `api_bail!(not_found, "task {id} does not exist")`.
#[macro_export]
macro_rules! api_bail {
    ($kind:ident, $($arg:tt)+) => {
        return ::core::result::Result::Err(::anyhow::Error::new(
            $crate::protocol::ApiError::$kind(::std::format!($($arg)+)),
        ))
    };
}

/// Like `anyhow::ensure!`, but fails with a typed [`ApiError`].
#[macro_export]
macro_rules! api_ensure {
    ($cond:expr, $kind:ident, $($arg:tt)+) => {
        if !($cond) {
            $crate::api_bail!($kind, $($arg)+);
        }
    };
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ApiError {}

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
        #[serde(default)]
        active_only: bool,
        #[serde(default)]
        limit: Option<usize>,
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
    UserSetMailEvents {
        username: String,
        default_mail_events: Vec<String>,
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
    Error(ApiError),
}
