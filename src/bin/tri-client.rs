use anyhow::{Context, Result};
use clap::Parser;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use tokio::process::Command;
use tokio::sync::watch;
use tokio::time::{Duration, Instant, sleep, timeout};
use tri::client;
use tri::model::{
    NodeHeartbeat, NodeRegistration, ObservedUnit, RunningTask, TaskId, TaskResult, TaskState,
};
use tri::protocol::{Request, Response};
use tri::{init_logging, parse_bytes};

#[derive(Debug, Parser)]
#[command(name = "tri-client", about = "tri compute-node client")]
struct Args {
    #[arg(long, env = "TRI_NODE", required_unless_present = "check")]
    name: Option<String>,
    /// Verify resource enforcement in a temporary unit, without joining a queue.
    #[arg(long)]
    check: bool,
    /// Run task units through the system manager as this non-root account (client requires root).
    #[arg(long, env = "TRI_TASK_USER", conflicts_with_all = ["allow_users", "allow_group"])]
    task_user: Option<String>,
    /// Allow tasks from these comma-separated non-root Linux accounts (client requires root).
    #[arg(long, env = "TRI_ALLOW_USERS", value_delimiter = ',')]
    allow_users: Vec<String>,
    /// Allow tasks from any non-root Linux account in this group (client requires root).
    #[arg(long, env = "TRI_ALLOW_GROUP")]
    allow_group: Option<String>,
    /// Non-root account to use for `--check` and startup capability probes in multi-user mode.
    #[arg(long, env = "TRI_CHECK_USER")]
    check_user: Option<String>,
    #[arg(long, env = "TRI_NODE_ADDRESS", default_value = "unknown")]
    address: String,
    #[arg(long, env = "TRI_NODE_CPUS", default_value_t = 1)]
    cpus: u32,
    #[arg(long, env = "TRI_NODE_MEMORY", default_value = "1G", value_parser = parse_bytes)]
    memory: u64,
    #[arg(long, env = "TRI_NODE_GPUS", default_value_t = 0)]
    gpus: u32,
    #[arg(long, env = "TRI_NODE_GPU_DEVICES", value_delimiter = ',')]
    gpu_devices: Vec<String>,
    #[arg(long, env = "TRI_NODE_SCRATCH", default_value = "/tmp/tri-scratch")]
    scratch: String,
}

#[derive(Debug, Clone)]
enum ExecutionMode {
    UserManager {
        current_user: Option<String>,
    },
    SystemSingleUser(String),
    SystemMultiUser {
        allow_users: Vec<String>,
        allow_group: Option<String>,
        check_user: Option<String>,
    },
}

impl ExecutionMode {
    fn is_system_manager(&self) -> bool {
        !matches!(self, Self::UserManager { .. })
    }

    fn probe_user(&self) -> Option<&str> {
        match self {
            Self::UserManager { .. } => None,
            Self::SystemSingleUser(user) => Some(user.as_str()),
            Self::SystemMultiUser {
                check_user,
                allow_users,
                ..
            } => check_user
                .as_deref()
                .or_else(|| allow_users.first().map(String::as_str)),
        }
    }

    fn scratch_path(
        &self,
        scratch_root: &str,
        task_id: TaskId,
        owner: Option<&str>,
    ) -> std::path::PathBuf {
        match self {
            Self::SystemMultiUser { .. } => std::path::Path::new(scratch_root)
                .join(owner.unwrap_or("unknown"))
                .join(task_id.to_string()),
            _ => std::path::Path::new(scratch_root).join(task_id.to_string()),
        }
    }

    fn resolve_task_user(&self, owner: Option<&str>) -> Result<Option<String>> {
        match self {
            Self::UserManager { current_user } => {
                if let Some(owner) = owner {
                    let current = current_user.as_deref().context(
                        "cannot determine local username to verify task owner in user mode",
                    )?;
                    anyhow::ensure!(
                        owner == current,
                        "user-mode node only accepts tasks for {current}, got {owner}"
                    );
                }
                Ok(None)
            }
            Self::SystemSingleUser(user) => {
                if let Some(owner) = owner {
                    anyhow::ensure!(
                        owner == user,
                        "node only accepts tasks for {user}, got {owner}"
                    );
                }
                Ok(Some(user.clone()))
            }
            Self::SystemMultiUser {
                allow_users,
                allow_group,
                ..
            } => {
                let owner = owner.context("multi-user node requires a task owner")?;
                tri::model::validate_username(owner)?;
                verify_non_root_account(owner)?;
                let in_users = allow_users.iter().any(|allowed| allowed == owner);
                let in_group = match allow_group.as_deref() {
                    Some(group) => user_in_group(owner, group)?,
                    None => false,
                };
                anyhow::ensure!(
                    in_users || in_group,
                    "user {owner:?} is not authorized on this compute node"
                );
                Ok(Some(owner.to_owned()))
            }
        }
    }

    fn capabilities(&self) -> Vec<String> {
        match self {
            Self::UserManager { current_user } => current_user
                .as_ref()
                .map(|user| vec![format!("task_user:{user}")])
                .unwrap_or_default(),
            Self::SystemSingleUser(user) => vec![format!("task_user:{user}")],
            Self::SystemMultiUser {
                allow_users,
                allow_group,
                ..
            } => {
                let mut caps = vec!["multi_user".to_owned()];
                let mut users = std::collections::BTreeSet::new();
                for user in allow_users {
                    users.insert(user.clone());
                }
                let mut resolved_group = None;
                if let Some(group) = allow_group {
                    if let Ok(members) = tri::group_members(group) {
                        for member in members {
                            users.insert(member);
                        }
                        resolved_group = Some(group.clone());
                    }
                    caps.push(format!("allow_group:{group}"));
                    if let Some(resolved) = resolved_group {
                        caps.push(format!("allow_group_resolved:{resolved}"));
                    }
                }
                for user in users {
                    caps.push(format!("allow_user:{user}"));
                }
                caps
            }
        }
    }
}

static EXECUTION_MODE: OnceLock<ExecutionMode> = OnceLock::new();

fn execution_mode() -> &'static ExecutionMode {
    EXECUTION_MODE
        .get()
        .expect("execution mode not initialized")
}

fn verify_non_root_account(user: &str) -> Result<()> {
    let (uid, _) = tri::lookup_user_ids(user)
        .with_context(|| format!("account {user:?} must name an existing non-root user"))?;
    anyhow::ensure!(
        uid != 0,
        "account {user:?} must name an existing non-root user"
    );
    Ok(())
}

fn user_in_group(user: &str, group: &str) -> Result<bool> {
    let output = std::process::Command::new("id")
        .args(["-Gn", "--", user])
        .output()?;
    if !output.status.success() {
        return Ok(false);
    }
    Ok(String::from_utf8_lossy(&output.stdout)
        .split_whitespace()
        .any(|g| g == group))
}

fn systemctl_command() -> Command {
    let mut command = Command::new("systemctl");
    if !execution_mode().is_system_manager() {
        command.arg("--user");
    }
    command
}

async fn create_directory_as(path: &std::path::Path, user: Option<&str>) -> Result<()> {
    if let Some(user) = user {
        let status = Command::new("runuser")
            .args(["-u", user, "--", "mkdir", "-p", "--"])
            .arg(path)
            .status()
            .await?;
        anyhow::ensure!(
            status.success(),
            "task account {user} cannot create {}",
            path.display()
        );
    } else {
        tokio::fs::create_dir_all(path).await?;
    }
    Ok(())
}

fn ensure_safe_multi_user_scratch_root(path: &std::path::Path) -> Result<()> {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            anyhow::ensure!(
                !meta.file_type().is_symlink() && meta.is_dir(),
                "scratch root {} must be a real directory (not a symlink)",
                path.display()
            );
            anyhow::ensure!(
                meta.uid() == 0,
                "refusing to use multi-user scratch root {} owned by uid {} (must be owned by root)",
                path.display(),
                meta.uid()
            );
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            std::fs::create_dir_all(path)
                .with_context(|| format!("creating scratch root {}", path.display()))?;
        }
        Err(error) => return Err(error).context("inspecting scratch root"),
    }
    let dir = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)
        .with_context(|| format!("opening scratch root {}", path.display()))?;
    let meta = dir.metadata()?;
    anyhow::ensure!(
        meta.uid() == 0,
        "scratch root {} must be owned by root",
        path.display()
    );
    let rc = unsafe { libc::fchmod(dir.as_raw_fd(), 0o755) };
    anyhow::ensure!(
        rc == 0,
        "failed to set mode 0755 on {}: {}",
        path.display(),
        std::io::Error::last_os_error()
    );
    Ok(())
}

fn ensure_multi_user_scratch_owner_dir(scratch_root: &str, owner: &str) -> Result<()> {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

    ensure_safe_multi_user_scratch_root(std::path::Path::new(scratch_root))?;
    let (uid, gid) = tri::lookup_user_ids(owner)?;
    anyhow::ensure!(uid != 0, "cannot prepare scratch directory for root");
    let owner_dir = std::path::Path::new(scratch_root).join(owner);
    match std::fs::create_dir(&owner_dir) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => {
            return Err(error).with_context(|| {
                format!("creating private scratch directory {}", owner_dir.display())
            });
        }
    }
    let dir = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(&owner_dir)
        .with_context(|| format!("opening private scratch directory {}", owner_dir.display()))?;
    let meta = dir.metadata()?;
    anyhow::ensure!(
        meta.uid() == 0 || meta.uid() == uid,
        "private scratch directory {} has unexpected owner uid {} (expected root or {uid})",
        owner_dir.display(),
        meta.uid()
    );
    let rc = unsafe { libc::fchown(dir.as_raw_fd(), uid, gid) };
    anyhow::ensure!(
        rc == 0,
        "failed to chown {}: {}",
        owner_dir.display(),
        std::io::Error::last_os_error()
    );
    let rc = unsafe { libc::fchmod(dir.as_raw_fd(), 0o700) };
    anyhow::ensure!(
        rc == 0,
        "failed to chmod {}: {}",
        owner_dir.display(),
        std::io::Error::last_os_error()
    );
    Ok(())
}

fn write_limits_file(
    scratch: &std::path::Path,
    task_id: TaskId,
    attempt: u32,
    limits: &tri::resources::Limits,
    run_user: Option<&str>,
) -> Result<std::path::PathBuf> {
    use std::io::Write;
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::OpenOptionsExt;

    let path = scratch.join(format!(".tri-limits-{task_id}-{attempt}.json"));
    let _ = std::fs::remove_file(&path);
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&path)
        .with_context(|| format!("creating private limits file {}", path.display()))?;
    if let Some(user) = run_user {
        let (uid, gid) = tri::lookup_user_ids(user)?;
        anyhow::ensure!(uid != 0, "cannot chown limits file to root");
        let rc = unsafe { libc::fchown(file.as_raw_fd(), uid, gid) };
        anyhow::ensure!(
            rc == 0,
            "failed to chown limits file {}: {}",
            path.display(),
            std::io::Error::last_os_error()
        );
    }
    let payload = serde_json::to_vec(limits)?;
    file.write_all(&payload)?;
    file.flush()?;
    Ok(path)
}

async fn remove_scratch_as(path: &std::path::Path, user: Option<&str>) -> Result<()> {
    if let Some(user) = user {
        let status = Command::new("runuser")
            .args(["-u", user, "--", "rm", "-rf", "--"])
            .arg(path)
            .status()
            .await?;
        anyhow::ensure!(
            status.success(),
            "task account {user} cannot remove {}",
            path.display()
        );
    } else if execution_mode().is_system_manager() {
        // Never remove user-associated paths directly as root if no valid task user was resolved.
        return Ok(());
    } else if let Err(error) = tokio::fs::remove_dir_all(path).await
        && error.kind() != std::io::ErrorKind::NotFound
    {
        return Err(error.into());
    }
    Ok(())
}

fn current_process_username() -> Option<String> {
    tri::resolve_uid_username(unsafe { libc::geteuid() }).ok()
}

struct LocalTask {
    task_id: TaskId,
    run_user: Option<String>,
    unit: String,
    lease_id: Option<String>,
    attempt: u32,
    timeout_seconds: Option<u64>,
    scratch: std::path::PathBuf,
    completion: Option<TaskCompletion>,
    pending_stop: Option<TaskCompletion>,
    enforcement_failure: Option<String>,
    pending_verification: Option<tri::model::Task>,
}

struct TaskCompletion {
    state: TaskState,
    exit_code: Option<i32>,
    error: Option<String>,
}

// Keep lease renewal independent of slow systemd, filesystem, and completion work.
// Pending starts and unacknowledged completions must also retain their leases.
struct Heartbeats {
    tasks: Arc<Mutex<HashMap<TaskId, RunningTask>>>,
    cancellations: watch::Receiver<Vec<TaskId>>,
    worker: tokio::task::JoinHandle<()>,
}

impl Heartbeats {
    fn start(node: String) -> Self {
        let tasks = Arc::new(Mutex::new(HashMap::<TaskId, RunningTask>::new()));
        let snapshot = tasks.clone();
        let (cancel_tx, cancellations) = watch::channel(Vec::new());
        let worker = tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(2));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let running_tasks: Vec<_> = snapshot
                    .lock()
                    .expect("heartbeat tasks mutex poisoned")
                    .values()
                    .cloned()
                    .collect();
                let response = client::tcp(&Request::Heartbeat {
                    heartbeat: NodeHeartbeat {
                        name: node.clone(),
                        running_tasks,
                    },
                })
                .await;
                match response {
                    Ok(Response::Heartbeat { cancel }) => {
                        if cancel_tx.send(cancel).is_err() {
                            break;
                        }
                    }
                    other => tracing::warn!(?other, "heartbeat failed; retrying"),
                }
            }
        });
        Self {
            tasks,
            cancellations,
            worker,
        }
    }

    fn track(&self, task: &tri::model::Task) {
        self.tasks
            .lock()
            .expect("heartbeat tasks mutex poisoned")
            .insert(
                task.id,
                RunningTask {
                    id: task.id,
                    lease_id: task.lease_id.clone(),
                },
            );
    }

    fn forget(&self, id: TaskId) {
        self.tasks
            .lock()
            .expect("heartbeat tasks mutex poisoned")
            .remove(&id);
    }
}

impl Drop for Heartbeats {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let raw: Vec<String> = std::env::args().collect();
    if raw.get(1).is_some_and(|arg| arg == "__run-task") {
        if raw.get(2).is_some_and(|arg| arg == "--limits-file") {
            anyhow::ensure!(
                raw.len() >= 6 && raw[4] == "--",
                "invalid internal task invocation"
            );
            tri::resources::exec_guarded_from_file(std::path::Path::new(&raw[3]), &raw[5..]);
        }
        anyhow::ensure!(
            raw.len() >= 5 && raw[3] == "--",
            "invalid internal task invocation"
        );
        tri::resources::exec_guarded(&raw[2], &raw[4..]);
    }
    init_logging();
    let args = Args::parse();
    let allow_users: Vec<String> = args
        .allow_users
        .into_iter()
        .map(|u| u.trim().to_owned())
        .filter(|u| !u.is_empty())
        .collect();
    let allow_group = args
        .allow_group
        .map(|g| g.trim().to_owned())
        .filter(|g| !g.is_empty());
    let check_user = args
        .check_user
        .map(|u| u.trim().to_owned())
        .filter(|u| !u.is_empty());

    let mode = if let Some(user) = args.task_user {
        anyhow::ensure!(
            unsafe { libc::geteuid() } == 0,
            "--task-user requires a root-owned system service"
        );
        verify_non_root_account(&user)?;
        ExecutionMode::SystemSingleUser(user)
    } else if !allow_users.is_empty() || allow_group.is_some() {
        anyhow::ensure!(
            unsafe { libc::geteuid() } == 0,
            "--allow-users and --allow-group require a root-owned system service"
        );
        for user in &allow_users {
            tri::model::validate_username(user)?;
            verify_non_root_account(user)?;
        }
        if let Some(user) = &check_user {
            tri::model::validate_username(user)?;
            verify_non_root_account(user)?;
        }
        ExecutionMode::SystemMultiUser {
            allow_users,
            allow_group,
            check_user,
        }
    } else {
        anyhow::ensure!(
            unsafe { libc::geteuid() } != 0,
            "root clients must set --task-user, --allow-users, or --allow-group"
        );
        ExecutionMode::UserManager {
            current_user: current_process_username(),
        }
    };
    EXECUTION_MODE
        .set(mode)
        .expect("execution mode already initialized");
    if !args.check {
        match execution_mode() {
            ExecutionMode::SystemMultiUser { .. } => {
                ensure_safe_multi_user_scratch_root(std::path::Path::new(&args.scratch))?;
            }
            ExecutionMode::SystemSingleUser(user) => {
                create_directory_as(std::path::Path::new(&args.scratch), Some(user)).await?;
            }
            ExecutionMode::UserManager { .. } => {
                create_directory_as(std::path::Path::new(&args.scratch), None).await?;
            }
        }
    }
    let explicit_gpu_devices: Vec<String> = args
        .gpu_devices
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect();
    let gpu_devices = if explicit_gpu_devices.is_empty() {
        (0..args.gpus)
            .map(|index| format!("/dev/nvidia{index}"))
            .collect()
    } else {
        explicit_gpu_devices
    };
    anyhow::ensure!(
        gpu_devices.len() >= args.gpus as usize,
        "TRI_NODE_GPU_DEVICES must list at least TRI_NODE_GPUS device paths"
    );
    if args.check {
        check_resource_enforcement(&gpu_devices)?;
        println!("CPU, memory, swap, and unallocated GPU access checks passed");
        return Ok(());
    }
    let node_name = args.name.context("node name is required")?;
    check_transport_security(execution_mode().is_system_manager()).await?;
    let registration = NodeRegistration {
        name: node_name.clone(),
        address: args.address.clone(),
        cpu_total: args.cpus,
        memory_bytes: args.memory,
        gpu_total: args.gpus,
        scratch: args.scratch.clone(),
        gpu_devices: gpu_devices.clone(),
        capabilities: node_capabilities(&gpu_devices),
    };

    loop {
        match client::tcp(&Request::Register {
            node: registration.clone(),
        })
        .await
        {
            Ok(Response::Ok) => break,
            Ok(other) => tracing::warn!(?other, "unexpected registration response"),
            Err(error) => {
                tracing::warn!(error = %format_args!("{error:#}"), "registration failed; retrying")
            }
        }
        sleep(Duration::from_secs(2)).await;
    }

    let heartbeats = Heartbeats::start(node_name.clone());
    let mut running: HashMap<TaskId, LocalTask> = HashMap::new();
    if let Err(error) = reconcile_units(&node_name, &args.scratch, &mut running, &heartbeats).await
    {
        tracing::warn!(error = %format_args!("{error:#}"), "initial task reconciliation failed");
    }
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut next_registration = Instant::now() + Duration::from_secs(10);
    loop {
        for local in running.values_mut() {
            if local.completion.is_none() {
                if local.pending_stop.is_some() {
                    match stop_task_unit(&local.unit).await {
                        Ok(()) => {
                            local.completion = local.pending_stop.take();
                        }
                        Err(error) => {
                            tracing::warn!(
                                task = local.task_id,
                                error = %format_args!("{error:#}"),
                                "task stop not confirmed; retaining allocation"
                            );
                        }
                    }
                } else if let Some(reason) = &local.enforcement_failure {
                    match stop_task_unit(&local.unit).await {
                        Ok(()) => {
                            local.completion = Some(TaskCompletion {
                                state: TaskState::Fail,
                                exit_code: None,
                                error: Some(reason.clone()),
                            })
                        }
                        Err(error) => {
                            tracing::warn!(error = %format_args!("{error:#}"), unit = %local.unit, "unsafe task stop not confirmed; retrying")
                        }
                    }
                } else {
                    match poll_task(&local.unit, local.timeout_seconds).await {
                        Ok(PollOutcome::Finished(completion)) => {
                            match stop_task_unit(&local.unit).await {
                                Ok(()) => {
                                    local.completion = Some(completion);
                                }
                                Err(error) => {
                                    tracing::warn!(
                                        task = local.task_id,
                                        error = %format_args!("{error:#}"),
                                        "task stop not confirmed; retaining allocation"
                                    );
                                    local.pending_stop = Some(completion);
                                }
                            }
                        }
                        Ok(PollOutcome::Running) => {
                            if let Some(task) = local.pending_verification.as_ref() {
                                match verify_adopted_unit(&local.unit, task).await {
                                    VerifyOutcome::Verified => {
                                        local.pending_verification = None;
                                    }
                                    VerifyOutcome::Retry(error) => {
                                        tracing::warn!(
                                            task = local.task_id,
                                            error = %format_args!("{error:#}"),
                                            "adopted task verification failed transiently; retrying"
                                        );
                                    }
                                    VerifyOutcome::Violation(error) => {
                                        local.pending_verification = None;
                                        local.enforcement_failure = Some(format!(
                                            "resource enforcement failed during reconciliation: {error:#}"
                                        ));
                                    }
                                }
                            }
                        }
                        Ok(PollOutcome::Transitioning) => {}
                        Err(error) => {
                            tracing::warn!(task = local.task_id, error = %format_args!("{error:#}"), "task inspection failed; retaining allocation and retrying")
                        }
                    }
                }
            }
        }
        let mut acknowledged = Vec::new();
        for (id, local) in &running {
            let Some(result) = &local.completion else {
                continue;
            };
            let response = client::tcp(&Request::Complete {
                result: TaskResult {
                    id: *id,
                    node: Some(node_name.clone()),
                    state: result.state.clone(),
                    exit_code: result.exit_code,
                    error: result.error.clone(),
                    attempt: local.attempt,
                    lease_id: local.lease_id.clone(),
                },
            })
            .await;
            if matches!(response, Ok(Response::Ok)) {
                acknowledged.push(*id);
            } else {
                tracing::warn!(
                    task = id,
                    ?response,
                    "completion not acknowledged; retrying"
                );
            }
        }
        for id in acknowledged {
            if let Some(local) = running.remove(&id) {
                heartbeats.forget(id);
                if let Err(error) =
                    remove_scratch_as(&local.scratch, local.run_user.as_deref()).await
                {
                    tracing::warn!(task = id, error = %format_args!("{error:#}"), "failed to remove task scratch directory");
                }
                cleanup_task_unit(&local.unit).await;
            }
        }

        let now = Instant::now();
        if now >= next_registration {
            match client::tcp(&Request::Register {
                node: registration.clone(),
            })
            .await
            {
                Ok(Response::Ok) => {
                    next_registration = Instant::now() + Duration::from_secs(10);
                    if let Err(error) =
                        reconcile_units(&node_name, &args.scratch, &mut running, &heartbeats).await
                    {
                        tracing::warn!(error = %format_args!("{error:#}"), "task reconciliation failed");
                    }
                }
                Ok(other) => {
                    tracing::warn!(?other, "unexpected re-registration response");
                    next_registration = Instant::now() + Duration::from_secs(2);
                }
                Err(error) => {
                    tracing::warn!(error = %format_args!("{error:#}"), "registration failed; retrying");
                    next_registration = Instant::now() + Duration::from_secs(2);
                }
            }
        }

        let cancel = heartbeats.cancellations.borrow().clone();
        for id in cancel {
            if let Some(local) = running.get_mut(&id)
                && local.completion.is_none()
                && local.pending_stop.is_none()
            {
                match stop_task_unit(&local.unit).await {
                    Ok(()) => {
                        // systemctl stop waits for the stop job, including
                        // KillMode=control-group cleanup. The unit may be
                        // unloaded immediately afterwards: retain the ack.
                        local.completion = Some(TaskCompletion {
                            state: TaskState::Cancel,
                            exit_code: None,
                            error: Some("cancel confirmed by node".into()),
                        });
                    }
                    Err(error) => {
                        tracing::warn!(task = id, error = %format_args!("{error:#}"), "cancel not confirmed; retrying")
                    }
                }
            }
        }

        if running.len() < args.cpus as usize
            && let Ok(Response::Assignment(Some(assignment))) = client::tcp(&Request::Poll {
                node: node_name.clone(),
            })
            .await
        {
            heartbeats.track(&assignment.task);
            match spawn_task(
                &assignment.task,
                &assignment.cpus,
                &assignment.gpus,
                &args.scratch,
                &gpu_devices,
            )
            .await
            {
                Ok(Some(local)) => {
                    running.insert(assignment.task.id, local);
                }
                Ok(None) => {
                    heartbeats.forget(assignment.task.id);
                }
                Err(error) => {
                    let task = &assignment.task;
                    let run_user = execution_mode()
                        .resolve_task_user(task.owner.as_deref())
                        .ok()
                        .flatten();
                    let local = LocalTask {
                        task_id: task.id,
                        run_user,
                        unit: format!("tri-task-{}-{}", task.id, task.attempt),
                        lease_id: task.lease_id.clone(),
                        attempt: task.attempt,
                        timeout_seconds: task.spec.timeout_seconds,
                        scratch: execution_mode().scratch_path(
                            &args.scratch,
                            task.id,
                            task.owner.as_deref(),
                        ),
                        completion: None,
                        pending_stop: None,
                        enforcement_failure: Some(format!("task startup failed: {error:#}")),
                        pending_verification: None,
                    };
                    // A partially started unit must be stopped before releasing its allocation.
                    running.insert(task.id, local);
                }
            }
        }
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                tracing::info!(node = %node_name, "received SIGINT; shutting down tri-client");
                break;
            }
            _ = sigterm.recv() => {
                tracing::info!(node = %node_name, "received SIGTERM; shutting down tri-client");
                break;
            }
            _ = sleep(Duration::from_millis(250)) => {}
        }
    }
    Ok(())
}

/// Refuse to let a root-owned client accept work over an unauthenticated channel: anyone
/// able to impersonate the server could otherwise run commands as any allowed account.
async fn check_transport_security(system_manager: bool) -> Result<()> {
    let addr = tri::tcp_addr();
    if tri::tls::client_tls(&addr)?.is_some() {
        return Ok(());
    }
    // Only exempt literal loopback socket addresses (e.g. 127.0.0.1:7400 or [::1]:7400)
    // so DNS rebinding cannot bypass the root-client TLS requirement between startup and RPCs.
    let loopback = addr
        .parse::<std::net::SocketAddr>()
        .is_ok_and(|sa| sa.ip().is_loopback());
    if loopback {
        return Ok(());
    }
    let insecure_ok = std::env::var("TRI_ALLOW_INSECURE_TRANSPORT")
        .ok()
        .is_some_and(|v| matches!(v.trim(), "1" | "true" | "yes"));
    if system_manager && !insecure_ok {
        anyhow::bail!(
            "refusing to run a root-owned compute client against {addr} without TLS: a forged server could run commands as any allowed user. Set TRI_TLS_SERVER_FINGERPRINT (printed by tri-server) or TRI_TLS_CA, or set TRI_ALLOW_INSECURE_TRANSPORT=1 if the link is already protected (e.g. WireGuard)"
        );
    }
    tracing::warn!(
        %addr,
        "server connection is not encrypted or authenticated; set TRI_TLS_SERVER_FINGERPRINT or TRI_TLS_CA"
    );
    Ok(())
}

fn node_capabilities(gpu_devices: &[String]) -> Vec<String> {
    let mut capabilities = execution_mode().capabilities();
    let is_system = execution_mode().is_system_manager();
    let cgroup_controllers = (if is_system {
        Ok(std::path::PathBuf::from("/sys/fs/cgroup"))
    } else {
        tri::resources::user_manager_cgroup()
    })
    .and_then(|path| Ok(std::fs::read_to_string(path.join("cgroup.controllers"))?))
    .ok();
    if cgroup_controllers.is_some() {
        capabilities.push("cgroup_v2".to_owned());
    }
    if let Some(controllers) = cgroup_controllers {
        for controller in ["cpuset", "cpu", "memory"] {
            if controllers
                .split_whitespace()
                .any(|item| item == controller)
            {
                capabilities.push(format!("cgroup:{controller}"));
            }
        }
    }
    let mut manager = std::process::Command::new("systemctl");
    if !is_system {
        manager.arg("--user");
    }
    if manager
        .args(["show-environment"])
        .output()
        .is_ok_and(|output| output.status.success())
    {
        capabilities.push(
            if is_system {
                "systemd_system"
            } else {
                "systemd_user"
            }
            .to_owned(),
        );
    }
    if capabilities.iter().any(|item| item == "cgroup:cpuset")
        && capabilities.iter().any(|item| item == "cgroup:memory")
    {
        match check_resource_enforcement(gpu_devices) {
            Ok(()) => capabilities.push("resource_enforcement".to_owned()),
            Err(error) => {
                tracing::warn!(error = %format_args!("{error:#}"), "resource enforcement probe failed")
            }
        }
    }
    for device in gpu_devices {
        if std::path::Path::new(device).exists() {
            capabilities.push(format!("gpu_device:{device}"));
        }
    }
    capabilities
}

/// No tri-task prefix: this diagnostic must not be reconciled as queue work.
fn check_resource_enforcement(gpu_devices: &[String]) -> Result<()> {
    let is_system = execution_mode().is_system_manager();
    let probe_user = execution_mode().probe_user();
    if is_system {
        anyhow::ensure!(
            probe_user.is_some(),
            "multi-user resource check requires --check-user or --allow-users"
        );
    }
    let status = std::fs::read_to_string("/proc/self/status")?;
    let cpus = status
        .lines()
        .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
        .context("cannot read current CPU affinity")?;
    let cpu = tri::resources::parse_set(cpus.trim())?
        .into_iter()
        .next()
        .context("no usable CPU")?;
    let limits = tri::resources::Limits {
        cpus: cpu.to_string(),
        memory_bytes: 64 * 1024 * 1024,
        gpu_devices: gpu_devices.to_vec(),
        assigned_gpus: String::new(),
        environment: vec![],
        stdout_path: None,
        stderr_path: None,
    };
    let unit = format!(
        "tri-resource-check-{}-{}",
        std::process::id(),
        tri::now_seconds()
    );
    let mut probe = std::process::Command::new("systemd-run");
    if let Some(user) = probe_user {
        probe.args(["--property", &format!("User={user}")]);
    } else {
        probe.arg("--user");
    }
    let output = probe
        .args([
            "--quiet",
            "--wait",
            "--collect",
            "--unit",
            &unit,
            "--property",
            &format!("AllowedCPUs={cpu}"),
            "--property",
            "MemoryMax=64M",
            "--property",
            "MemorySwapMax=0",
            "--property",
            "RuntimeMaxSec=15",
            "--property",
            "DevicePolicy=closed",
            "--property",
            "StandardOutput=journal",
            "--property",
            "StandardError=journal",
        ])
        .arg(std::env::current_exe()?)
        .arg("__run-task")
        .arg(serde_json::to_string(&limits)?)
        .arg("--")
        .arg("/usr/bin/true")
        .output()
        .context("starting resource enforcement diagnostic")?;
    // Passing pipe descriptors from a service into PID 1 can be rejected by
    // SELinux. Use journal output, as normal task units do, and retrieve it on
    // failure so the guard's diagnostic is still visible to --check callers.
    let journal_hint = if is_system {
        format!("journalctl -u {unit}.service -n 30 --no-pager")
    } else {
        format!("journalctl --user -u {unit}.service -n 30 --no-pager")
    };
    let journal = if !output.status.success() {
        let mut cmd = std::process::Command::new("journalctl");
        if !is_system {
            cmd.arg("--user");
        }
        cmd.args([
            "-u",
            &format!("{unit}.service"),
            "-n",
            "30",
            "--no-pager",
            "-o",
            "cat",
        ])
        .output()
        .map(|result| String::from_utf8_lossy(&result.stdout).into_owned())
        .unwrap_or_default()
    } else {
        String::new()
    };
    anyhow::ensure!(
        output.status.success(),
        "resource enforcement probe failed ({}, unit {unit}.service): {}\n{}\nSee: {journal_hint}",
        output.status,
        String::from_utf8_lossy(&output.stderr).trim(),
        journal.trim()
    );
    Ok(())
}

async fn spawn_task(
    task: &tri::model::Task,
    cpus: &str,
    gpus: &str,
    scratch_root: &str,
    gpu_devices: &[String],
) -> Result<Option<LocalTask>> {
    anyhow::ensure!(!task.spec.command.is_empty(), "empty command");
    let run_user = execution_mode().resolve_task_user(task.owner.as_deref())?;
    let scratch = execution_mode().scratch_path(scratch_root, task.id, task.owner.as_deref());
    if matches!(execution_mode(), ExecutionMode::SystemMultiUser { .. })
        && let Some(owner) = run_user.as_deref()
    {
        ensure_multi_user_scratch_owner_dir(scratch_root, owner)?;
    }
    create_directory_as(&scratch, run_user.as_deref()).await?;
    if let Some(parent) = std::path::Path::new(&task.stdout_path).parent()
        && !parent.as_os_str().is_empty()
    {
        create_directory_as(parent, run_user.as_deref()).await?;
    }
    if task.stderr_path != task.stdout_path
        && let Some(parent) = std::path::Path::new(&task.stderr_path).parent()
        && !parent.as_os_str().is_empty()
    {
        create_directory_as(parent, run_user.as_deref()).await?;
    }
    let workdir = if task.spec.scratch_cwd {
        scratch.clone()
    } else if let Some(cwd) = &task.spec.cwd {
        std::path::PathBuf::from(cwd)
    } else {
        std::env::current_dir()?
    };
    let unit = format!("tri-task-{}-{}", task.id, task.attempt);
    let mut command = Command::new("systemd-run");
    if let Some(user) = run_user.as_deref() {
        command.args(["--property", &format!("User={user}")]);
    } else {
        command.arg("--user");
    }
    command.args([
        "--quiet",
        "--no-block",
        "--remain-after-exit",
        "--service-type=exec",
        "--unit",
        &unit,
        "--working-directory",
    ]);
    command.arg(&workdir);
    command.args([
        "--property",
        &if run_user.is_some() {
            "StandardOutput=journal".to_owned()
        } else {
            format!("StandardOutput=append:{}", task.stdout_path)
        },
        "--property",
        &if run_user.is_some() {
            "StandardError=journal".to_owned()
        } else {
            format!("StandardError=append:{}", task.stderr_path)
        },
        "--property",
        "OOMPolicy=stop",
        "--property",
        "KillMode=control-group",
        "--property",
        "NoNewPrivileges=yes",
    ]);
    if task.spec.requested_mem_bytes > 0 {
        let memory_max = tri::resources::aligned_memory_limit(task.spec.requested_mem_bytes);
        command.args([
            "--property",
            &format!("MemoryMax={memory_max}"),
            "--property",
            "MemorySwapMax=0",
        ]);
    }
    if let Some(timeout) = task.spec.timeout_seconds {
        command.args(["--property", &format!("RuntimeMaxSec={timeout}")]);
    }
    if !cpus.is_empty() {
        command.args(["--property", &format!("AllowedCPUs={cpus}")]);
    }
    if let Some(cwd) = &task.spec.cwd {
        command.args(["--setenv", &format!("TRI_JOB_CWD={cwd}")]);
    }
    command.args([
        "--setenv",
        &format!("TRI_TASK_ID={}", task.id),
        "--setenv",
        &format!("TRI_SCRATCH={}", scratch.display()),
        "--setenv",
        &format!("TMPDIR={}", scratch.display()),
    ]);
    // Apply the device allowlist even to CPU-only jobs.
    command.args(["--property", "DevicePolicy=closed"]);
    for device in standard_device_paths() {
        command.args(["--property", &format!("DeviceAllow={device} rwm")]);
    }
    if !gpus.is_empty() {
        for device in tri::resources::gpu_support_devices() {
            command.args(["--property", &format!("DeviceAllow={device} rwm")]);
        }
        for index in tri::resources::parse_set(gpus)? {
            let device = gpu_devices
                .get(index as usize)
                .with_context(|| format!("no device path configured for GPU {index}"))?;
            command.args(["--property", &format!("DeviceAllow={device} rwm")]);
        }
    }
    let limits = tri::resources::Limits {
        cpus: cpus.to_owned(),
        memory_bytes: task.spec.requested_mem_bytes,
        gpu_devices: gpu_devices.to_vec(),
        assigned_gpus: gpus.to_owned(),
        environment: task.spec.env.clone(),
        stdout_path: run_user.as_ref().map(|_| task.stdout_path.clone()),
        stderr_path: run_user.as_ref().map(|_| task.stderr_path.clone()),
    };
    anyhow::ensure!(
        tri::resources::parse_set(cpus)?.len() == task.spec.requested_cpu as usize,
        "CPU assignment does not match reservation"
    );
    anyhow::ensure!(
        tri::resources::parse_set(gpus)?.len() == task.spec.requested_gpus as usize,
        "GPU assignment does not match reservation"
    );
    // Write Limits (including user environment variables) to a private 0600 file
    // rather than argv so secrets are never exposed via /proc/<pid>/cmdline or systemd.
    let limits_path = write_limits_file(
        &scratch,
        task.id,
        task.attempt,
        &limits,
        run_user.as_deref(),
    )?;
    // Reuse this executable so installation does not require another helper.
    command.arg(std::env::current_exe()?);
    command
        .arg("__run-task")
        .arg("--limits-file")
        .arg(&limits_path)
        .arg("--");
    command.args(&task.spec.command);
    let status = match command.status().await {
        Ok(status) => status,
        Err(error) => {
            let _ = std::fs::remove_file(&limits_path);
            return Err(error).with_context(|| format!("starting task service for {}", task.id));
        }
    };
    if !status.success() {
        let _ = std::fs::remove_file(&limits_path);
        anyhow::bail!(
            "systemd-run could not start task {} (status {})",
            task.id,
            status
        );
    }
    Ok(Some(LocalTask {
        task_id: task.id,
        run_user,
        unit,
        lease_id: task.lease_id.clone(),
        attempt: task.attempt,
        timeout_seconds: task.spec.timeout_seconds,
        scratch,
        completion: None,
        pending_stop: None,
        enforcement_failure: None,
        pending_verification: None,
    }))
}

async fn reconcile_units(
    node: &str,
    scratch_root: &str,
    running: &mut HashMap<TaskId, LocalTask>,
    heartbeats: &Heartbeats,
) -> Result<()> {
    let (units, mut stop) = list_task_units().await?;
    let response = client::tcp(&Request::Reconcile {
        node: node.to_owned(),
        units,
    })
    .await?;
    let Response::Reconciled {
        adopt,
        stop: server_stop,
    } = response
    else {
        anyhow::bail!("unexpected task reconciliation response: {response:?}")
    };
    stop.extend(server_stop);
    for task in &adopt {
        heartbeats.track(task);
    }
    for unit in stop {
        tracing::warn!(%unit, "reconciliation stopping obsolete or unrecognized task unit");
        match stop_task_unit(&unit).await {
            Ok(()) => reset_failed_task_unit(&unit).await,
            Err(error) => {
                tracing::warn!(error = %format_args!("{error:#}"), %unit, "failed to stop orphan task unit");
            }
        }
    }
    for task in adopt {
        if running.contains_key(&task.id) {
            continue;
        }
        let unit = format!("tri-task-{}-{}", task.id, task.attempt);
        let local = local_task_from_task(&task, unit, scratch_root);
        running.insert(task.id, local);
    }
    Ok(())
}

enum VerifyOutcome {
    Verified,
    Retry(anyhow::Error),
    Violation(anyhow::Error),
}

enum PollOutcome {
    Running,
    Transitioning,
    Finished(TaskCompletion),
}

async fn verify_adopted_unit(unit: &str, task: &tri::model::Task) -> VerifyOutcome {
    let output = match timeout(
        Duration::from_secs(5),
        systemctl_command()
            .kill_on_drop(true)
            .args([
                "show",
                &format!("{unit}.service"),
                "-p",
                "ControlGroup",
                "-p",
                "ExecStart",
            ])
            .output(),
    )
    .await
    {
        Ok(Ok(output)) => output,
        Ok(Err(error)) => return VerifyOutcome::Retry(error.into()),
        Err(_) => {
            return VerifyOutcome::Retry(anyhow::anyhow!(
                "timed out inspecting adopted task {unit}"
            ));
        }
    };
    if !output.status.success() {
        return VerifyOutcome::Retry(anyhow::anyhow!(
            "cannot inspect adopted task {unit}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    let text = match String::from_utf8(output.stdout) {
        Ok(text) => text,
        Err(error) => return VerifyOutcome::Retry(error.into()),
    };
    let fields: HashMap<_, _> = text
        .lines()
        .filter_map(|line| line.split_once('='))
        .collect();
    let executable = match std::env::current_exe() {
        Ok(executable) => executable,
        Err(error) => return VerifyOutcome::Retry(error.into()),
    };
    let prefix = format!("argv[]={}", executable.display());
    if !fields
        .get("ExecStart")
        .is_some_and(|value| value.contains(&format!("{prefix} __run-task ")))
    {
        return VerifyOutcome::Violation(anyhow::anyhow!(
            "legacy task has no resource verification guard; drain tasks before upgrading"
        ));
    }
    let control_group = fields
        .get("ControlGroup")
        .copied()
        .unwrap_or_default()
        .trim();
    if control_group.is_empty() {
        return VerifyOutcome::Retry(anyhow::anyhow!(
            "adopted task {unit} has no active cgroup yet or already exited"
        ));
    }
    let path =
        match tri::resources::cgroup_path(std::path::Path::new("/sys/fs/cgroup"), control_group) {
            Ok(path) => path,
            Err(error) => return VerifyOutcome::Violation(error),
        };
    let Some(cpus) = task.assigned_cpus.clone() else {
        return VerifyOutcome::Violation(anyhow::anyhow!("task has no CPU assignment"));
    };
    match tri::resources::verify_cgroup(
        &path,
        &tri::resources::Limits {
            cpus,
            memory_bytes: task.spec.requested_mem_bytes,
            gpu_devices: vec![],
            assigned_gpus: task.assigned_gpus.clone().unwrap_or_default(),
            environment: vec![],
            stdout_path: None,
            stderr_path: None,
        },
    ) {
        Ok(()) => VerifyOutcome::Verified,
        Err(error) => VerifyOutcome::Violation(error),
    }
}

async fn list_task_units() -> Result<(Vec<ObservedUnit>, Vec<String>)> {
    let output = timeout(
        Duration::from_secs(10),
        systemctl_command()
            .kill_on_drop(true)
            .args([
                "list-units",
                "--all",
                "--plain",
                "--no-legend",
                "tri-task-*.service",
            ])
            .output(),
    )
    .await
    .context("listing tri task units timed out")?
    .context("listing tri task units")?;
    anyhow::ensure!(
        output.status.success(),
        "systemctl could not list task units: {}",
        String::from_utf8_lossy(&output.stderr).trim()
    );
    let mut units = Vec::new();
    let mut stop = Vec::new();
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        let Some(unit) = line.split_whitespace().next() else {
            continue;
        };
        let unit = unit.strip_suffix(".service").unwrap_or(unit);
        if let Some((task_id, attempt)) = parse_task_unit(unit) {
            units.push(ObservedUnit {
                unit: unit.to_owned(),
                task_id,
                attempt,
            });
        } else {
            stop.push(unit.to_owned());
        }
    }
    Ok((units, stop))
}

fn parse_task_unit(unit: &str) -> Option<(TaskId, u32)> {
    let suffix = unit.strip_prefix("tri-task-")?;
    let (id, attempt) = suffix.rsplit_once('-')?;
    Some((id.parse().ok()?, attempt.parse().ok()?))
}

fn local_task_from_task(task: &tri::model::Task, unit: String, scratch_root: &str) -> LocalTask {
    let run_user = execution_mode()
        .resolve_task_user(task.owner.as_deref())
        .ok()
        .flatten();
    let scratch = execution_mode().scratch_path(scratch_root, task.id, task.owner.as_deref());
    LocalTask {
        task_id: task.id,
        run_user,
        unit,
        lease_id: task.lease_id.clone(),
        attempt: task.attempt,
        timeout_seconds: task.spec.timeout_seconds,
        scratch,
        completion: None,
        pending_stop: None,
        enforcement_failure: None,
        pending_verification: Some(task.clone()),
    }
}

fn standard_device_paths() -> [&'static str; 5] {
    [
        "/dev/null",
        "/dev/zero",
        "/dev/full",
        "/dev/random",
        "/dev/urandom",
    ]
}

async fn poll_task(unit: &str, timeout_seconds: Option<u64>) -> Result<PollOutcome> {
    let unit = format!("{unit}.service");
    let output = timeout(
        Duration::from_secs(5),
        systemctl_command()
            .kill_on_drop(true)
            .args([
                "show",
                &unit,
                "-p",
                "LoadState",
                "-p",
                "ActiveState",
                "-p",
                "SubState",
                "-p",
                "Result",
                "-p",
                "ExecMainCode",
                "-p",
                "ExecMainStatus",
            ])
            .output(),
    )
    .await
    .context("task inspection timed out")?
    .with_context(|| format!("checking task service {unit}"))?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let fields = stdout
        .lines()
        .filter_map(|line| line.split_once('='))
        .collect::<HashMap<_, _>>();
    if fields.get("LoadState") == Some(&"not-found") {
        return Ok(PollOutcome::Finished(TaskCompletion {
            state: TaskState::Fail,
            exit_code: None,
            error: Some(format!(
                "task service {unit} disappeared; exit status unavailable"
            )),
        }));
    }
    anyhow::ensure!(
        output.status.success(),
        "systemctl could not inspect task service {unit}: {}",
        String::from_utf8_lossy(&output.stderr).trim()
    );
    let active = fields.get("ActiveState").copied().unwrap_or_default();
    let sub = fields.get("SubState").copied().unwrap_or_default();
    if active == "activating" || active == "deactivating" {
        return Ok(PollOutcome::Transitioning);
    }
    if active == "active" && sub != "exited" {
        return Ok(PollOutcome::Running);
    }
    let result = fields.get("Result").copied().unwrap_or_default();
    let status = fields
        .get("ExecMainStatus")
        .and_then(|value| value.parse::<i32>().ok());
    if status == Some(tri::resources::ENFORCEMENT_EXIT_CODE) && result == "exit-code" {
        return Ok(PollOutcome::Finished(TaskCompletion {
            state: TaskState::Fail,
            exit_code: status,
            error: Some("resource enforcement verification failed; see task stderr".into()),
        }));
    }
    if result == "oom-kill" {
        return Ok(PollOutcome::Finished(TaskCompletion {
            state: TaskState::Fail,
            exit_code: None,
            error: Some("memory limit exceeded (MemoryMax)".into()),
        }));
    }
    if result == "timeout" {
        return Ok(PollOutcome::Finished(TaskCompletion {
            state: TaskState::TimedOut,
            exit_code: status,
            error: Some(format!(
                "task exceeded timeout of {} seconds",
                timeout_seconds.unwrap_or_default()
            )),
        }));
    }
    let success = result == "success" && status == Some(0);
    Ok(PollOutcome::Finished(TaskCompletion {
        state: if success {
            TaskState::Done
        } else {
            TaskState::Fail
        },
        exit_code: status,
        error: (!success).then(|| {
            if let Some(status) = status {
                format!("task exited with status {status}")
            } else {
                format!("task ended with systemd result {result}")
            }
        }),
    }))
}

async fn stop_task_unit(unit: &str) -> Result<()> {
    anyhow::ensure!(
        unit.starts_with("tri-task-")
            && unit.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'),
        "refusing to stop a non-task unit"
    );
    let unit = format!("{unit}.service");
    let status = timeout(
        Duration::from_secs(10),
        systemctl_command()
            .kill_on_drop(true)
            .args(["stop", &unit])
            .status(),
    )
    .await
    .with_context(|| format!("stopping task service {unit} timed out"))?
    .with_context(|| format!("stopping task service {unit}"))?;
    if !status.success() {
        let missing = timeout(
            Duration::from_secs(5),
            systemctl_command()
                .kill_on_drop(true)
                .args(["show", &unit, "-p", "LoadState"])
                .output(),
        )
        .await??;
        anyhow::ensure!(
            String::from_utf8_lossy(&missing.stdout)
                .lines()
                .any(|line| line == "LoadState=not-found"),
            "systemctl could not stop task service {unit}"
        );
    }
    Ok(())
}

async fn reset_failed_task_unit(unit: &str) {
    let _ = timeout(
        Duration::from_secs(5),
        systemctl_command()
            .kill_on_drop(true)
            .args(["reset-failed", &format!("{unit}.service")])
            .status(),
    )
    .await;
}

async fn cleanup_task_unit(unit: &str) {
    let _ = stop_task_unit(unit).await;
    reset_failed_task_unit(unit).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_task_unit_identity() {
        assert_eq!(parse_task_unit("tri-task-42-3"), Some((42, 3)));
        assert_eq!(parse_task_unit("tri-task-42-3.service"), None);
        assert_eq!(parse_task_unit("tri-task-invalid"), None);
    }

    #[test]
    fn execution_mode_isolates_multi_user_scratch_and_capabilities() {
        let single = ExecutionMode::SystemSingleUser("alice".into());
        assert_eq!(single.capabilities(), vec!["task_user:alice"]);
        assert_eq!(
            single.scratch_path("/scratch", 42, Some("alice")),
            std::path::PathBuf::from("/scratch/42")
        );
        assert!(single.resolve_task_user(Some("bob")).is_err());

        let multi = ExecutionMode::SystemMultiUser {
            allow_users: vec!["alice".into(), "bob".into()],
            allow_group: Some("tri-nonexistent-group-xyz".into()),
            check_user: Some("alice".into()),
        };
        assert_eq!(
            multi.capabilities(),
            vec![
                "multi_user",
                "allow_group:tri-nonexistent-group-xyz",
                "allow_user:alice",
                "allow_user:bob",
            ]
        );
        assert_eq!(
            multi.scratch_path("/scratch", 42, Some("alice")),
            std::path::PathBuf::from("/scratch/alice/42")
        );
        assert_eq!(multi.probe_user(), Some("alice"));
        assert!(multi.resolve_task_user(None).is_err());
        assert!(multi.resolve_task_user(Some("root")).is_err());

        let user_mode = ExecutionMode::UserManager {
            current_user: Some("alice".into()),
        };
        assert_eq!(user_mode.capabilities(), vec!["task_user:alice"]);
        assert!(user_mode.resolve_task_user(Some("alice")).is_ok());
        assert!(user_mode.resolve_task_user(Some("bob")).is_err());
        assert!(user_mode.resolve_task_user(None).is_ok());
    }
}
