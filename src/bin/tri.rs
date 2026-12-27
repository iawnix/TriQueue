use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand};
use std::fs;
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use tokio::time::{Duration, sleep};
use tri::client;
use tri::model::{TaskSpec, UserRole, parse_mail_events};
use tri::output;
use tri::protocol::{Request, Response};
use tri::skill::{self, SkillEnv, SkillScope, SkillTarget};
use tri::{command_to_string, init_logging, parse_bytes, required_command};

#[derive(Debug, Parser)]
#[command(
    name = "tri",
    version,
    about = "Lightweight task queue CLI for small Linux clusters"
)]
struct Cli {
    /// Emit machine-readable JSON output.
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Submit a command or shell job script.
    #[command(alias = "submit")]
    Sub(Box<SubArgs>),
    /// List queued and active tasks (use --all for completed history).
    Ls(LsArgs),
    /// Show details, attempt history, or events for one task.
    #[command(alias = "stat")]
    Show(ShowArgs),
    /// Read or follow a task's output log.
    Log(LogArgs),
    /// Wait until a task reaches a terminal state (exits non-zero unless done).
    Wait(WaitArgs),
    /// Request cancellation of one or more tasks.
    #[command(alias = "del")]
    Cancel(CancelArgs),
    /// Open the interactive terminal dashboard.
    Top,
    /// Show compute nodes and validate runtime capabilities.
    Node(NodeArgs),
    /// View or manage user accounts and email notification preferences.
    User(UserArgs),
    /// Cluster administration commands (administrator only).
    Admin(AdminArgs),
    /// Install or inspect the AI agent skill for Codex, Antigravity, Pi, and DeepSeek Harness.
    Skill(SkillArgs),
}

#[derive(Debug, Args)]
struct SubArgs {
    #[arg(short = 'n', long)]
    name: Option<String>,
    #[arg(short = 'c', long)]
    cpu: Option<u32>,
    #[arg(
        short = 'm',
        long,
        value_parser = parse_mem,
        help = "memory reservation and limit (default: 1G)"
    )]
    mem: Option<u64>,
    #[arg(short = 'g', long)]
    gpu: Option<u32>,
    #[arg(short = 'w', long)]
    node: Option<String>,
    #[arg(
        long = "chdir",
        alias = "cwd",
        value_name = "DIR",
        help = "run the job from DIR (relative log paths use this directory)"
    )]
    chdir: Option<String>,
    #[arg(long, num_args = 0..=1, default_missing_value = "true", require_equals = true)]
    scratch_cwd: Option<bool>,
    #[arg(
        short = 'o',
        long,
        value_name = "PATH",
        help = "write standard output to PATH; %j is the task ID"
    )]
    output: Option<String>,
    #[arg(
        short = 'e',
        long,
        value_name = "PATH",
        help = "write standard error to PATH; %j is the task ID"
    )]
    error: Option<String>,
    #[arg(long, value_parser = parse_env)]
    env: Vec<(String, String)>,

    #[arg(
        long = "after",
        value_name = "ID",
        help_heading = "Workflow & Notification Options"
    )]
    after: Vec<i64>,
    #[arg(
        long,
        value_name = "SECONDS",
        value_parser = parse_timeout,
        help_heading = "Workflow & Notification Options"
    )]
    timeout: Option<u64>,
    #[arg(
        long = "mail-type",
        value_name = "EVENTS",
        help = "email notification events: none, all, or comma-separated begin,end,fail,cancel",
        help_heading = "Workflow & Notification Options"
    )]
    mail_type: Option<String>,
    #[arg(
        long,
        value_name = "ID",
        help_heading = "Workflow & Notification Options"
    )]
    external_id: Option<String>,
    #[arg(
        long,
        alias = "idempotency-key",
        value_name = "ID",
        help_heading = "Workflow & Notification Options"
    )]
    request_id: Option<String>,
    /// Maximum executions, including explicit retries after a confirmed stop.
    #[arg(
        long,
        default_value_t = 1,
        help_heading = "Workflow & Notification Options"
    )]
    max_attempts: u32,

    #[arg(required = true, trailing_var_arg = true)]
    command: Vec<String>,
}

#[derive(Debug, Args)]
struct LsArgs {
    /// Show all tasks, including completed and terminal records.
    #[arg(short = 'a', long)]
    all: bool,
    /// Filter tasks by state (implies showing matching terminal tasks).
    #[arg(long)]
    state: Option<String>,
    /// Show only tasks submitted by the current user.
    #[arg(long, conflicts_with = "user")]
    mine: bool,
    /// Show only tasks submitted by USERNAME.
    #[arg(long, value_name = "USERNAME")]
    user: Option<String>,
    /// Show only the most recent N matching tasks.
    #[arg(short = 'n', long, value_name = "N")]
    limit: Option<usize>,
}

#[derive(Debug, Args)]
struct ShowArgs {
    /// Numeric task ID.
    #[arg(
        required_unless_present = "external_id",
        conflicts_with = "external_id"
    )]
    id: Option<i64>,
    /// Look up a task by its external workflow identifier.
    #[arg(long, value_name = "ID")]
    external_id: Option<String>,
    /// Show durable execution attempts (requires a numeric task ID).
    #[arg(long, requires = "id")]
    history: bool,
    /// Show the task's event timeline (requires a numeric task ID).
    #[arg(long, requires = "id")]
    events: bool,
}

#[derive(Debug, Args)]
struct LogArgs {
    id: i64,
    #[arg(long, default_value_t = false)]
    stderr: bool,
    #[arg(short = 'f', long, default_value_t = false)]
    follow: bool,
}

#[derive(Debug, Args)]
struct WaitArgs {
    /// Numeric task ID to wait for.
    id: i64,
    /// Polling interval in milliseconds.
    #[arg(long, default_value_t = 500, value_name = "MS")]
    interval: u64,
}

#[derive(Debug, Args)]
struct CancelArgs {
    /// One or more numeric task IDs to cancel.
    #[arg(required = true)]
    ids: Vec<i64>,
}

#[derive(Debug, Args)]
struct NodeArgs {
    /// Validate registered nodes' runtime capabilities.
    #[arg(long)]
    check: bool,
}

#[derive(Debug, Args)]
struct UserArgs {
    #[command(subcommand)]
    command: Option<UserCommand>,
}

#[derive(Debug, Subcommand)]
enum UserCommand {
    /// Show your profile and notification settings.
    Me,
    /// Set or clear a user's email address (defaults to your own account).
    SetEmail {
        /// Target username (administrator only).
        #[arg(long)]
        user: Option<String>,
        /// Email address to bind.
        #[arg(required_unless_present = "clear", conflicts_with = "clear")]
        email: Option<String>,
        /// Remove the configured email address.
        #[arg(long)]
        clear: bool,
    },
    /// Set default task email notification events (e.g. end,fail | all | none).
    SetMailType {
        /// Target username (administrator only; defaults to your own account).
        #[arg(long)]
        user: Option<String>,
        /// Comma-separated events: begin,end,fail,cancel, all, or none.
        events: String,
    },
    /// List all registered users (administrator only).
    #[command(alias = "list")]
    Ls,
    /// Register a new user (administrator only).
    Add {
        username: String,
        #[arg(long, default_value = "user")]
        role: UserRole,
        #[arg(long)]
        email: Option<String>,
        #[arg(long = "mail-type", default_value = "none")]
        mail_type: String,
    },
    /// Change a user's role between 'user' and 'admin' (administrator only).
    SetRole { username: String, role: UserRole },
    /// Enable a user account (administrator only).
    Enable { username: String },
    /// Disable a user account (administrator only).
    Disable { username: String },
}

#[derive(Debug, Args)]
struct AdminArgs {
    #[command(subcommand)]
    command: AdminCommand,
}

#[derive(Debug, Subcommand)]
enum AdminCommand {
    /// Assert that an unresolved execution has stopped and cannot start late.
    ConfirmStopped {
        id: i64,
        #[arg(long)]
        attempt: u32,
        /// Record how the old execution was verified stopped.
        #[arg(long)]
        reason: String,
        /// Requeue after confirmed stop, within the task's max_attempts limit.
        #[arg(long)]
        retry: bool,
    },
    /// Remove completed task records and old notification history.
    Clean {
        /// Remove terminal tasks older than this many seconds (default: 30 days).
        #[arg(long, conflicts_with = "all")]
        older_than: Option<u64>,
        /// Remove all terminal tasks, including recent ones.
        #[arg(short = 'a', long)]
        all: bool,
    },
    /// Send a test email through the configured SMTP server.
    TestMail {
        /// Override recipient email address (defaults to your configured email).
        #[arg(long)]
        to: Option<String>,
    },
}

#[derive(Debug, Args)]
struct SkillArgs {
    #[command(subcommand)]
    command: SkillCommand,
}

#[derive(Debug, Subcommand)]
enum SkillCommand {
    /// Install or update the TriQueue agent skill for Codex, Antigravity, Pi, and DeepSeek Harness.
    Install {
        /// Target locations: auto (default: agents+antigravity), all, agents, antigravity, codex, pi, dsh.
        #[arg(long, value_delimiter = ',')]
        target: Vec<SkillTarget>,
        /// Install into the current project's .agents/skills/triqueue (shared by all four platforms).
        #[arg(long)]
        project: bool,
        /// Explicit project directory when using --project (defaults to current working directory).
        #[arg(long, value_name = "DIR", requires = "project")]
        dir: Option<PathBuf>,
    },
    /// Show installation status for each supported agent skill directory.
    Status {
        /// Inspect project-level skill directories instead of user-level directories.
        #[arg(long)]
        project: bool,
        /// Explicit project directory when using --project (defaults to current working directory).
        #[arg(long, value_name = "DIR", requires = "project")]
        dir: Option<PathBuf>,
    },
    /// Remove the installed TriQueue agent skill.
    Uninstall {
        /// Target locations to remove (defaults to canonical targets plus any detected optional targets; use 'all' for every target).
        #[arg(long, value_delimiter = ',')]
        target: Vec<SkillTarget>,
        /// Remove from the project's .agents/skills/triqueue instead of user-level directories.
        #[arg(long)]
        project: bool,
        /// Explicit project directory when using --project (defaults to current working directory).
        #[arg(long, value_name = "DIR", requires = "project")]
        dir: Option<PathBuf>,
    },
    /// Print the embedded SKILL.md to stdout.
    Print,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let json = cli.json;
    let result = match cli.command {
        Command::Sub(args) => run_sub(*args, json).await,
        Command::Ls(args) => run_ls(args, json).await,
        Command::Show(args) => run_show(args, json).await,
        Command::Log(args) => {
            if json {
                bail!("--json is not supported by 'tri log'");
            }
            run_log(args).await
        }
        Command::Wait(args) => run_wait(args, json).await,
        Command::Cancel(args) => run_cancel(args, json).await,
        Command::Top => {
            if json {
                bail!("--json is not supported by 'tri top'");
            }
            init_logging();
            tri::tui::run().await
        }
        Command::Node(args) => run_node(args, json).await,
        Command::User(args) => run_user(args, json).await,
        Command::Admin(args) => run_admin(args, json).await,
        Command::Skill(args) => run_skill(args, json),
    };
    if let Err(error) = result {
        if json {
            output::json_error(&error);
        }
        return Err(error);
    }
    Ok(())
}

async fn run_sub(args: SubArgs, json: bool) -> Result<()> {
    required_command(&args.command)?;
    let chdir = args
        .chdir
        .map(|dir| {
            let path = PathBuf::from(&dir);
            if path.is_absolute() {
                Ok(dir)
            } else {
                Ok::<_, anyhow::Error>(
                    std::env::current_dir()?
                        .join(path)
                        .to_string_lossy()
                        .into_owned(),
                )
            }
        })
        .transpose()?;
    let cli_mail_events = args
        .mail_type
        .as_deref()
        .map(parse_mail_events)
        .transpose()?;

    let script = script_path(&args.command)?;
    let (
        name,
        requested_cpu,
        requested_mem_bytes,
        requested_gpus,
        scratch_cwd,
        requested_node,
        cwd,
        output_path,
        error_path,
        timeout,
        mail_events,
        command,
    ) = if let Some(script_path) = script {
        let metadata = parse_script_metadata(&script_path)?;
        let script_name = script_path
            .file_stem()
            .and_then(|name| name.to_str())
            .unwrap_or("script")
            .to_owned();
        let script_cwd = script_path
            .parent()
            .map(|path| path.to_string_lossy().into_owned());
        let mut command = vec![
            "bash".to_owned(),
            script_path.to_string_lossy().into_owned(),
        ];
        command.extend(args.command.iter().skip(1).cloned());
        (
            args.name.or(metadata.name).unwrap_or(script_name),
            args.cpu.or(metadata.cpu).unwrap_or(1),
            args.mem
                .or(metadata.mem)
                .unwrap_or(tri::resources::DEFAULT_MEMORY_BYTES),
            args.gpu.or(metadata.gpu).unwrap_or(0),
            args.scratch_cwd.or(metadata.scratch_cwd).unwrap_or(false),
            args.node.or(metadata.node),
            chdir.or(script_cwd),
            args.output.or(metadata.output),
            args.error.or(metadata.error),
            args.timeout.or(metadata.timeout),
            cli_mail_events.or(metadata.mail_events),
            command,
        )
    } else {
        let submit_cwd = std::env::current_dir()
            .ok()
            .map(|path| path.to_string_lossy().into_owned());
        (
            args.name.unwrap_or_else(|| "task".to_owned()),
            args.cpu.unwrap_or(1),
            args.mem.unwrap_or(tri::resources::DEFAULT_MEMORY_BYTES),
            args.gpu.unwrap_or(0),
            args.scratch_cwd.unwrap_or(false),
            args.node,
            chdir.or(submit_cwd),
            args.output,
            args.error,
            args.timeout,
            cli_mail_events,
            args.command,
        )
    };

    if !json {
        eprintln!("submitting {}", command_to_string(&command));
    }
    let response = client::local(&Request::Submit {
        request_id: args.request_id,
        spec: TaskSpec {
            name,
            command,
            external_id: args.external_id,
            timeout_seconds: timeout,
            requested_cpu,
            requested_mem_bytes,
            requested_gpus,
            scratch_cwd,
            requested_node,
            cwd,
            env: args.env,
            output_path,
            error_path,
            depends_on: args.after,
            max_attempts: args.max_attempts,
            mail_events,
        },
    })
    .await?;
    match response {
        Response::Submitted { task, created } if json => output::submission_json(&task, created)?,
        Response::Submitted { task, .. } => println!("{}", task.id),
        other => bail!("unexpected response: {other:?}"),
    }
    Ok(())
}

async fn run_ls(args: LsArgs, json: bool) -> Result<()> {
    let show_all = args.all || args.state.is_some() || args.limit.is_some();
    let response = client::local(&Request::List {
        state: args.state,
        owner: args.user,
        mine: args.mine,
        active_only: !show_all && json,
        limit: args.limit,
    })
    .await?;
    match response {
        Response::Tasks(tasks) if json => output::tasks_json(&tasks)?,
        Response::Tasks(tasks) if show_all => output::tasks(&tasks),
        Response::Tasks(tasks) => output::queue(&tasks),
        other => bail!("unexpected response: {other:?}"),
    }
    Ok(())
}

async fn run_show(args: ShowArgs, json: bool) -> Result<()> {
    let request = if args.history || args.events {
        Request::History {
            id: args.id.unwrap(),
        }
    } else if let Some(id) = args.id {
        Request::Get { id }
    } else if let Some(external_id) = args.external_id {
        Request::GetExternal { external_id }
    } else {
        bail!("provide a task ID or --external-id");
    };
    match client::local(&request).await? {
        Response::History(history) if json => {
            println!("{}", serde_json::to_string_pretty(&history)?);
        }
        Response::History(history) => {
            if args.history {
                for attempt in &history.attempts {
                    let exit = attempt
                        .exit_code
                        .map_or_else(|| "--".to_owned(), |code| code.to_string());
                    println!(
                        "Attempt {}  {}  node={}  cpus={}  gpus={}  start={}  end={}  exit={exit}",
                        attempt.attempt,
                        attempt.state,
                        attempt.node.as_deref().unwrap_or("--"),
                        attempt.assigned_cpus.as_deref().unwrap_or("--"),
                        attempt.assigned_gpus.as_deref().unwrap_or("--"),
                        tri::format_timestamp(attempt.started_at.as_deref()),
                        tri::format_timestamp(attempt.finished_at.as_deref()),
                    );
                    if let Some(reason) = &attempt.error {
                        println!("  {reason}");
                    }
                }
                if history.attempts.is_empty() {
                    println!("No execution attempts recorded.");
                }
            }
            if args.events {
                for event in &history.events {
                    println!(
                        "{}  attempt={}  {}  {} -> {}  {}",
                        tri::format_timestamp(Some(&event.at)),
                        event.attempt,
                        event.kind,
                        event.from_state.as_deref().unwrap_or("--"),
                        event.to_state,
                        event.detail.as_deref().unwrap_or("")
                    );
                }
            }
        }
        Response::Task(task) if json => output::task_json(&task)?,
        Response::Task(task) => output::task(&task),
        other => bail!("unexpected response: {other:?}"),
    }
    Ok(())
}

fn drain_log(path: &str, offset: &mut u64, ignore_missing: bool) -> Result<()> {
    if path == "<hidden>" || path.is_empty() {
        bail!("the log path of another user's task is not visible to you");
    }
    match fs::File::open(path) {
        Ok(mut file) => {
            file.seek(SeekFrom::Start(*offset))?;
            let mut buf = Vec::new();
            file.read_to_end(&mut buf)?;
            if !buf.is_empty() {
                *offset += buf.len() as u64;
                let mut out = std::io::stdout().lock();
                out.write_all(&buf)?;
                out.flush()?;
            }
            Ok(())
        }
        Err(error) if ignore_missing && error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => bail!(
            "{path} does not exist on this host; the task may not have written output yet, or its log is on a node's local disk rather than storage shared with this host"
        ),
        Err(error) => Err(anyhow::Error::new(error).context(format!("reading {path}"))),
    }
}

async fn run_log(args: LogArgs) -> Result<()> {
    let initial = match client::local(&Request::Get { id: args.id }).await? {
        Response::Task(task) => task,
        other => bail!("unexpected response: {other:?}"),
    };
    let path = if args.stderr {
        initial.stderr_path
    } else {
        initial.stdout_path
    };
    let node_hint = initial.node.as_deref().unwrap_or("unassigned");
    let mut offset = 0u64;
    loop {
        drain_log(&path, &mut offset, args.follow).with_context(|| {
            format!(
                "opening log file {path} (task {} on node {node_hint}; 'tri log' reads local/shared paths directly)",
                args.id
            )
        })?;
        if !args.follow {
            break;
        }
        let task = match client::local(&Request::Get { id: args.id }).await? {
            Response::Task(task) => task,
            other => bail!("unexpected response: {other:?}"),
        };
        if task.finished_at.is_some()
            && matches!(
                task.state,
                tri::model::TaskState::Done
                    | tri::model::TaskState::Fail
                    | tri::model::TaskState::Cancel
                    | tri::model::TaskState::Lost
                    | tri::model::TaskState::Blocked
                    | tri::model::TaskState::TimedOut
            )
        {
            drain_log(&path, &mut offset, true)?;
            break;
        }
        sleep(Duration::from_millis(500)).await;
    }
    Ok(())
}

async fn run_wait(args: WaitArgs, json: bool) -> Result<()> {
    let poll_ms = args.interval.max(100);
    loop {
        let task = match client::local(&Request::Get { id: args.id }).await? {
            Response::Task(task) => task,
            other => bail!("unexpected response: {other:?}"),
        };
        let is_terminal = task.finished_at.is_some()
            && matches!(
                task.state,
                tri::model::TaskState::Done
                    | tri::model::TaskState::Fail
                    | tri::model::TaskState::Cancel
                    | tri::model::TaskState::Lost
                    | tri::model::TaskState::Blocked
                    | tri::model::TaskState::TimedOut
            );
        if is_terminal {
            if json {
                output::task_json(&task)?;
            } else {
                output::task(&task);
            }
            if task.state != tri::model::TaskState::Done {
                std::process::exit(1);
            }
            return Ok(());
        }
        sleep(Duration::from_millis(poll_ms)).await;
    }
}

async fn run_cancel(args: CancelArgs, json: bool) -> Result<()> {
    if args.ids.len() == 1 {
        let id = args.ids[0];
        match client::local(&Request::Cancel { id }).await? {
            Response::Task(task) if json => output::task_json(&task)?,
            Response::Task(task) => output::task(&task),
            other => bail!("unexpected response: {other:?}"),
        }
        return Ok(());
    }
    let mut cancelled = Vec::with_capacity(args.ids.len());
    for id in args.ids {
        match client::local(&Request::Cancel { id }).await? {
            Response::Task(task) => cancelled.push(task),
            other => bail!("unexpected response: {other:?}"),
        }
    }
    if json {
        output::tasks_json(&cancelled)?;
    } else {
        output::tasks(&cancelled);
    }
    Ok(())
}

async fn run_node(args: NodeArgs, json: bool) -> Result<()> {
    match client::local(&Request::Nodes).await? {
        Response::Nodes(nodes) => {
            if args.check {
                check_nodes(&nodes, !json)?;
            }
            if json {
                output::nodes_json(&nodes)?;
            } else {
                output::nodes(&nodes);
            }
        }
        other => bail!("unexpected response: {other:?}"),
    }
    Ok(())
}

fn check_nodes(nodes: &[tri::model::NodeInfo], print_ok: bool) -> Result<()> {
    anyhow::ensure!(!nodes.is_empty(), "no nodes are registered");
    let required = [
        "cgroup_v2",
        "cgroup:cpuset",
        "cgroup:cpu",
        "cgroup:memory",
        "resource_enforcement",
    ];
    let mut failed = false;
    for node in nodes {
        let mut missing = required
            .iter()
            .filter(|capability| !node.capabilities.iter().any(|item| item == **capability))
            .copied()
            .collect::<Vec<_>>();
        if !node
            .capabilities
            .iter()
            .any(|item| item == "systemd_user" || item == "systemd_system")
        {
            missing.push("systemd_manager");
        }
        if !node.online || node.quarantined || !missing.is_empty() {
            failed = true;
            eprintln!(
                "{}: unavailable={} quarantined={} missing={}",
                node.name,
                !node.online,
                node.quarantined,
                if missing.is_empty() {
                    "-".to_owned()
                } else {
                    missing.join(",")
                }
            );
        } else if print_ok {
            println!("{}: ok", node.name);
        }
    }
    anyhow::ensure!(!failed, "node capability check failed");
    Ok(())
}

async fn run_user(args: UserArgs, json: bool) -> Result<()> {
    let request = match args.command.unwrap_or(UserCommand::Me) {
        UserCommand::Me => Request::UserWhoami,
        UserCommand::SetEmail { user, email, clear } => {
            if let Some(username) = user {
                Request::UserSetEmail {
                    username,
                    email: if clear { None } else { email },
                }
            } else {
                Request::UserUpdateSelf {
                    email: if clear { None } else { email },
                    clear_email: clear,
                    default_mail_events: None,
                }
            }
        }
        UserCommand::SetMailType { user, events } => {
            let parsed = parse_mail_events(&events)?;
            if let Some(username) = user {
                Request::UserSetMailEvents {
                    username,
                    default_mail_events: parsed,
                }
            } else {
                Request::UserUpdateSelf {
                    email: None,
                    clear_email: false,
                    default_mail_events: Some(parsed),
                }
            }
        }
        UserCommand::Ls => Request::UserList,
        UserCommand::Add {
            username,
            role,
            email,
            mail_type,
        } => Request::UserAdd {
            username,
            role,
            email,
            default_mail_events: parse_mail_events(&mail_type)?,
        },
        UserCommand::SetRole { username, role } => Request::UserSetRole { username, role },
        UserCommand::Enable { username } => Request::UserSetEnabled {
            username,
            enabled: true,
        },
        UserCommand::Disable { username } => Request::UserSetEnabled {
            username,
            enabled: false,
        },
    };
    match client::local(&request).await? {
        Response::User(user) if json => output::user_json(&user)?,
        Response::User(user) => output::user(&user),
        Response::Users(users) if json => output::users_json(&users)?,
        Response::Users(users) => output::users(&users),
        other => bail!("unexpected response: {other:?}"),
    }
    Ok(())
}

async fn run_admin(args: AdminArgs, json: bool) -> Result<()> {
    let request = match args.command {
        AdminCommand::ConfirmStopped {
            id,
            attempt,
            reason,
            retry,
        } => Request::ConfirmStopped {
            id,
            attempt,
            reason,
            retry,
        },
        AdminCommand::Clean { older_than, all } => {
            let older_than_seconds = if all {
                None
            } else {
                Some(older_than.unwrap_or(30 * 24 * 60 * 60))
            };
            Request::Clean { older_than_seconds }
        }
        AdminCommand::TestMail { to } => Request::UserTestMail { recipient: to },
    };
    match client::local(&request).await? {
        Response::Task(task) if json => output::task_json(&task)?,
        Response::Task(task) => output::task(&task),
        Response::Cleaned { removed } if json => {
            println!("{}", serde_json::json!({ "removed": removed }));
        }
        Response::Cleaned { removed } => println!("removed {removed} tasks"),
        Response::Message(message) if json => {
            println!("{}", serde_json::json!({ "message": message }));
        }
        Response::Message(message) => println!("{message}"),
        other => bail!("unexpected response: {other:?}"),
    }
    Ok(())
}

fn resolve_skill_scope(project: bool, dir: Option<PathBuf>) -> Result<SkillScope> {
    if project {
        let root = match dir {
            Some(path) => path,
            None => std::env::current_dir().context("resolving current working directory")?,
        };
        Ok(SkillScope::Project(root))
    } else {
        Ok(SkillScope::User)
    }
}

fn format_ready_platforms(entries: &[skill::InstallEntry]) -> Option<String> {
    let ordered = [
        ("codex", "Codex ($triqueue)"),
        ("pi", "Pi (/skill:triqueue)"),
        ("antigravity", "Antigravity"),
        ("deepseek-harness", "DeepSeek Harness"),
    ];
    let labels: Vec<&str> = ordered
        .into_iter()
        .filter(|(id, _)| {
            entries
                .iter()
                .any(|entry| entry.platforms.iter().any(|p| p == id))
        })
        .map(|(_, label)| label)
        .collect();
    match labels.as_slice() {
        [] => None,
        [only] => Some((*only).to_owned()),
        [first, second] => Some(format!("{first} and {second}")),
        [head @ .., last] => Some(format!("{}, and {last}", head.join(", "))),
    }
}

fn run_skill(args: SkillArgs, json: bool) -> Result<()> {
    match args.command {
        SkillCommand::Install {
            target,
            project,
            dir,
        } => {
            let scope = resolve_skill_scope(project, dir)?;
            let env = SkillEnv::for_scope(&scope)?;
            let entries = skill::install(&env, &scope, &target)?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "skill": skill::SKILL_NAME,
                        "version": skill::SKILL_VERSION,
                        "scope": if project { "project" } else { "user" },
                        "entries": entries,
                    }))?
                );
            } else {
                for entry in &entries {
                    println!(
                        "{:<10} {:<12} {}  ({})",
                        entry.state,
                        entry.target,
                        entry.path,
                        entry.platforms.join(", ")
                    );
                }
                if let Some(ready) = format_ready_platforms(&entries) {
                    println!("\nReady for {ready}.");
                }
            }
        }
        SkillCommand::Status { project, dir } => {
            let scope = resolve_skill_scope(project, dir)?;
            let env = SkillEnv::for_scope(&scope)?;
            let entries = skill::status(&env, &scope);
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "skill": skill::SKILL_NAME,
                        "version": skill::SKILL_VERSION,
                        "scope": if project { "project" } else { "user" },
                        "entries": entries,
                    }))?
                );
            } else {
                for entry in &entries {
                    println!(
                        "{:<10} {:<12} {}  ({})",
                        entry.state,
                        entry.target,
                        entry.path,
                        entry.platforms.join(", ")
                    );
                }
            }
        }
        SkillCommand::Uninstall {
            target,
            project,
            dir,
        } => {
            let scope = resolve_skill_scope(project, dir)?;
            let env = SkillEnv::for_scope(&scope)?;
            let entries = skill::uninstall(&env, &scope, &target)?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "skill": skill::SKILL_NAME,
                        "version": skill::SKILL_VERSION,
                        "scope": if project { "project" } else { "user" },
                        "entries": entries,
                    }))?
                );
            } else {
                for entry in &entries {
                    let state = if entry.removed {
                        "removed"
                    } else {
                        "not_found"
                    };
                    println!("{:<10} {:<12} {}", state, entry.target, entry.path);
                }
            }
        }
        SkillCommand::Print => {
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "skill": skill::SKILL_NAME,
                        "version": skill::SKILL_VERSION,
                        "content": skill::skill_markdown(),
                    }))?
                );
            } else {
                print!("{}", skill::skill_markdown());
            }
        }
    }
    Ok(())
}

fn parse_timeout(value: &str) -> Result<u64, String> {
    let timeout = value
        .parse::<u64>()
        .map_err(|_| "timeout must be a positive number of seconds".to_owned())?;
    if timeout == 0 {
        Err("timeout must be greater than zero".into())
    } else {
        Ok(timeout)
    }
}

fn parse_env(value: &str) -> Result<(String, String), String> {
    value
        .split_once('=')
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .ok_or_else(|| "environment values must use KEY=VALUE".into())
}

fn validate_mem(bytes: u64) -> Result<u64> {
    let page = tri::resources::page_size();
    if bytes > 0 && bytes < page {
        bail!("memory limit must be at least {page} bytes (one page), or 0 for the default");
    }
    Ok(bytes)
}

fn parse_mem(value: &str) -> Result<u64> {
    validate_mem(parse_bytes(value)?)
}

fn parse_bool(value: &str) -> Result<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        other => bail!("invalid boolean value {other:?}; use true or false"),
    }
}

#[derive(Default)]
struct ScriptMetadata {
    name: Option<String>,
    node: Option<String>,
    cpu: Option<u32>,
    mem: Option<u64>,
    gpu: Option<u32>,
    scratch_cwd: Option<bool>,
    output: Option<String>,
    error: Option<String>,
    timeout: Option<u64>,
    mail_events: Option<Vec<String>>,
}

fn parse_script_metadata(path: &Path) -> Result<ScriptMetadata> {
    let content = fs::read_to_string(path)
        .with_context(|| format!("reading job script {}", path.display()))?;
    let mut metadata = ScriptMetadata::default();

    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with("#!") {
            continue;
        }
        if !trimmed.starts_with('#') {
            break;
        }

        let comment = trimmed.trim_start_matches('#').trim();
        let Some((key, value)) = comment.split_once(':').or_else(|| comment.split_once('=')) else {
            continue;
        };
        let key = key.trim().to_ascii_lowercase();
        let value = value.trim();
        match key.as_str() {
            "tri_name" => metadata.name = Some(value.to_owned()),
            "tri_node" => metadata.node = Some(value.to_owned()),
            "tri_cpu" => {
                let cpu = value
                    .parse::<u32>()
                    .with_context(|| format!("invalid tri_cpu value {value:?}"))?;
                if cpu == 0 {
                    bail!("tri_cpu must be greater than zero");
                }
                metadata.cpu = Some(cpu);
            }
            "tri_mem" => metadata.mem = Some(parse_mem(value)?),
            "tri_gpu" | "tri_gpus" => {
                let gpu = value
                    .parse::<u32>()
                    .with_context(|| format!("invalid tri_gpu value {value:?}"))?;
                metadata.gpu = Some(gpu);
            }
            "tri_scratch" | "tri_scratch_cwd" => {
                metadata.scratch_cwd = Some(parse_bool(value)?);
            }
            "tri_output" | "tri_out" => metadata.output = Some(value.to_owned()),
            "tri_error" | "tri_err" => metadata.error = Some(value.to_owned()),
            "tri_timeout" => {
                metadata.timeout = Some(
                    parse_timeout(value)
                        .map_err(|error| anyhow::anyhow!("invalid tri_timeout: {error}"))?,
                )
            }
            "tri_mail_type" | "tri_mail" => {
                metadata.mail_events = Some(parse_mail_events(value)?);
            }
            _ => {}
        }
    }

    Ok(metadata)
}

fn is_shell_shebang(line: &str) -> bool {
    let rest = line.trim_start_matches("#!").trim();
    let mut parts = rest.split_whitespace();
    let Some(interp) = parts.next() else {
        return false;
    };
    let basename = Path::new(interp)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("");
    let shell = if basename == "env" {
        parts
            .find(|arg| !arg.starts_with('-') && !arg.contains('='))
            .and_then(|arg| Path::new(arg).file_name())
            .and_then(|name| name.to_str())
            .unwrap_or("")
    } else {
        basename
    };
    matches!(shell, "sh" | "bash")
}

fn has_tri_header(text: &str) -> bool {
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with("#!") {
            continue;
        }
        if !trimmed.starts_with('#') {
            break;
        }
        let comment = trimmed.trim_start_matches('#').trim();
        if let Some((key, _)) = comment.split_once(':').or_else(|| comment.split_once('='))
            && key.trim().to_ascii_lowercase().starts_with("tri_")
        {
            return true;
        }
    }
    false
}

fn script_path(command: &[String]) -> Result<Option<PathBuf>> {
    let Some(candidate) = command.first() else {
        return Ok(None);
    };
    let path = Path::new(candidate);
    if !path.is_file() {
        return Ok(None);
    }
    let has_path_sep = candidate.contains('/');
    let has_shell_ext = path
        .extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| matches!(ext.to_ascii_lowercase().as_str(), "sh" | "bash"));
    let mut file =
        fs::File::open(path).with_context(|| format!("opening command {}", path.display()))?;
    let mut header = vec![0u8; 4096];
    let mut total = 0;
    while total < header.len() {
        match file.read(&mut header[total..]) {
            Ok(0) => break,
            Ok(n) => total += n,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) => return Err(error).context("reading command header"),
        }
    }
    header.truncate(total);
    if header.starts_with(b"\x7fELF") || header.contains(&0) {
        return Ok(None);
    }
    let Ok(text) = std::str::from_utf8(&header) else {
        return Ok(None);
    };
    if let Some(first_line) = text.lines().next()
        && first_line.starts_with("#!")
        && !is_shell_shebang(first_line)
    {
        return Ok(None);
    }
    if !has_path_sep && !has_shell_ext && !has_tri_header(text) {
        return Ok(None);
    }
    if path.is_absolute() {
        Ok(Some(path.to_path_buf()))
    } else {
        Ok(Some(std::env::current_dir()?.join(path)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn executable_path_is_not_treated_as_a_job_script() {
        let executable = std::env::current_exe().unwrap();
        let command = vec![executable.to_string_lossy().into_owned(), "--help".into()];
        assert!(script_path(&command).unwrap().is_none());
        assert!(
            script_path(&["python3".into(), "-c".into(), "pass".into()])
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn shell_script_still_supplies_job_metadata() {
        let path = std::env::temp_dir().join(format!("tri-sub-script-{}.sh", std::process::id()));
        fs::write(
            &path,
            "#!/bin/bash\n# tri_cpu: 2\n# tri_mem: 64M\n# tri_mail_type: end,fail\necho ok\n",
        )
        .unwrap();
        let detected = script_path(&[path.to_string_lossy().into_owned()])
            .unwrap()
            .unwrap();
        assert_eq!(detected, path);
        let metadata = parse_script_metadata(&detected).unwrap();
        assert_eq!(metadata.cpu, Some(2));
        assert_eq!(metadata.mem, Some(64 << 20));
        assert_eq!(
            metadata.mail_events,
            Some(vec!["end".to_owned(), "fail".to_owned()])
        );
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn non_shell_scripts_and_subpage_memory_are_handled_correctly() {
        let py_path =
            std::env::temp_dir().join(format!("tri-sub-python-{}.py", std::process::id()));
        fs::write(&py_path, "#!/usr/bin/env python3\nprint('hello')\n").unwrap();
        assert!(
            script_path(&[py_path.to_string_lossy().into_owned()])
                .unwrap()
                .is_none(),
            "python scripts must not be wrapped in bash"
        );
        fs::remove_file(py_path).unwrap();

        assert!(parse_mem("1K").is_err());
        assert_eq!(parse_mem("0").unwrap(), 0);
        assert_eq!(
            parse_mem(&tri::resources::page_size().to_string()).unwrap(),
            tri::resources::page_size()
        );
    }

    #[test]
    fn cli_subcommands_parse_cleanly() {
        let parsed = Cli::try_parse_from([
            "tri", "sub", "-n", "demo", "-c", "2", "-m", "4G", "-g", "1", "--", "echo", "hi",
        ])
        .unwrap();
        assert!(matches!(parsed.command, Command::Sub(_)));

        let parsed =
            Cli::try_parse_from(["tri", "ls", "--mine", "-a", "-n", "20", "--json"]).unwrap();
        assert!(parsed.json);
        assert!(matches!(parsed.command, Command::Ls(_)));

        let parsed = Cli::try_parse_from(["tri", "wait", "42", "--interval", "200"]).unwrap();
        assert!(matches!(parsed.command, Command::Wait(_)));

        let parsed = Cli::try_parse_from(["tri", "cancel", "1", "2", "3"]).unwrap();
        assert!(matches!(parsed.command, Command::Cancel(_)));

        let parsed = Cli::try_parse_from(["tri", "show", "42", "--history"]).unwrap();
        assert!(matches!(parsed.command, Command::Show(_)));

        let parsed = Cli::try_parse_from(["tri", "node", "--check"]).unwrap();
        assert!(matches!(parsed.command, Command::Node(_)));

        let parsed = Cli::try_parse_from(["tri", "user", "ls"]).unwrap();
        assert!(matches!(parsed.command, Command::User(_)));

        let parsed = Cli::try_parse_from([
            "tri",
            "user",
            "set-mail-type",
            "--user",
            "alice",
            "end,fail",
        ])
        .unwrap();
        assert!(matches!(parsed.command, Command::User(_)));

        let parsed = Cli::try_parse_from([
            "tri",
            "admin",
            "confirm-stopped",
            "42",
            "--attempt",
            "1",
            "--reason",
            "node powered off",
        ])
        .unwrap();
        assert!(matches!(parsed.command, Command::Admin(_)));

        let parsed = Cli::try_parse_from([
            "tri",
            "skill",
            "install",
            "--target",
            "codex,antigravity,pi,dsh",
            "--json",
        ])
        .unwrap();
        assert!(parsed.json);
        assert!(matches!(parsed.command, Command::Skill(_)));

        let parsed =
            Cli::try_parse_from(["tri", "skill", "status", "--project", "--dir", "/tmp"]).unwrap();
        assert!(matches!(parsed.command, Command::Skill(_)));

        let parsed = Cli::try_parse_from(["tri", "skill", "uninstall", "--target", "all"]).unwrap();
        assert!(matches!(parsed.command, Command::Skill(_)));

        let parsed = Cli::try_parse_from(["tri", "skill", "print"]).unwrap();
        assert!(matches!(parsed.command, Command::Skill(_)));
    }
}
