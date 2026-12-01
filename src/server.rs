use crate::mailer::{
    Mailer, SmtpConfig, allowed_domains_from_env, format_quarantine_email, format_task_email,
    validate_email,
};
use crate::model::{
    NodeHeartbeat, NodeInfo, NodeRegistration, Task, TaskId, TaskState, UserInfo, UserRole,
};
use crate::protocol::{ApiError, ErrorCode, PROTOCOL_VERSION, Request, Response, capabilities};
use crate::store::{DependencyStatus, LEASE_SECONDS, Store};
use crate::{socket_path, tcp_addr};
use anyhow::{Context, Result};
use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, UnixListener};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Caller {
    User {
        username: String,
        uid: u32,
        role: UserRole,
    },
    Node,
    /// In-process / legacy test context with full permissions.
    Internal,
}

impl Caller {
    pub fn is_admin(&self) -> bool {
        matches!(
            self,
            Self::User {
                role: UserRole::Admin,
                ..
            } | Self::Internal
        )
    }

    pub fn username(&self) -> Option<&str> {
        match self {
            Self::User { username, .. } => Some(username.as_str()),
            Self::Node | Self::Internal => None,
        }
    }
}

#[derive(Clone)]
pub struct Server {
    pub store: Arc<Store>,
    pub nodes: Arc<Mutex<HashMap<String, NodeInfo>>>,
    pub mailer: Option<Arc<Mailer>>,
    pub allowed_mail_domains: Arc<Vec<String>>,
    pub admin_emails: Arc<Vec<String>>,
    pub notifications_enabled: bool,
}

impl Server {
    pub fn new(store: Store) -> Self {
        Self {
            store: Arc::new(store),
            nodes: Arc::new(Mutex::new(HashMap::new())),
            mailer: None,
            allowed_mail_domains: Arc::new(allowed_domains_from_env()),
            admin_emails: Arc::new(Vec::new()),
            notifications_enabled: false,
        }
    }

    pub fn with_mailer(mut self, mailer: Arc<Mailer>) -> Self {
        let config = mailer.config();
        self.allowed_mail_domains = Arc::new(config.allowed_domains.clone());
        self.admin_emails = Arc::new(config.admin_emails.clone());
        self.mailer = Some(mailer);
        self.notifications_enabled = true;
        self
    }

    pub fn with_notifications_enabled(
        mut self,
        admin_emails: Vec<String>,
        allowed_domains: Vec<String>,
    ) -> Self {
        self.admin_emails = Arc::new(admin_emails);
        self.allowed_mail_domains = Arc::new(allowed_domains);
        self.notifications_enabled = true;
        self
    }

    pub async fn serve(mut self) -> Result<()> {
        if let Ok(raw_admins) = std::env::var("TRI_ADMINS") {
            let admins: Vec<String> = raw_admins
                .split(',')
                .map(|part| part.trim().to_owned())
                .filter(|part| !part.is_empty())
                .collect();
            self.store.ensure_admins(&admins)?;
        }
        if self.mailer.is_none()
            && let Some(smtp) = SmtpConfig::from_env()?
        {
            let mailer = Arc::new(Mailer::new(smtp)?);
            tracing::info!(host = %mailer.config().host, port = mailer.config().port, "SMTP notifications enabled");
            self = self.with_mailer(mailer);
        }
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let outbox_handle = if let Some(mailer) = self.mailer.clone() {
            let store = self.store.clone();
            let mut rx = shutdown_rx.clone();
            Some(tokio::spawn(async move {
                tokio::select! {
                    _ = crate::mailer::run_outbox_worker(store, mailer) => {}
                    _ = rx.changed() => {}
                }
            }))
        } else {
            None
        };

        let socket = socket_path();
        if let Some(parent) = socket.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let _ = tokio::fs::remove_file(&socket).await;
        let unix = UnixListener::bind(&socket)
            .with_context(|| format!("binding Unix socket {}", socket.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = parse_socket_mode()?;
            std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(mode)).with_context(
                || format!("setting permissions {:o} on {}", mode, socket.display()),
            )?;
        }
        let tcp = TcpListener::bind(tcp_addr()).await?;
        let node_token = std::env::var("TRI_NODE_TOKEN")
            .ok()
            .filter(|token| !token.trim().is_empty())
            .or_else(|| {
                std::env::var("TRI_AUTH_TOKEN")
                    .ok()
                    .filter(|token| !token.trim().is_empty())
            });
        let allow_unauth_tcp = std::env::var("TRI_ALLOW_UNAUTHENTICATED_TCP")
            .ok()
            .is_some_and(|v| matches!(v.trim(), "1" | "true" | "yes"));
        validate_tcp_bind_security(tcp.local_addr()?, node_token.is_some(), allow_unauth_tcp)?;
        if node_token.is_none() {
            tracing::warn!(
                addr = %tcp.local_addr()?,
                "TCP node authentication is disabled on loopback; set TRI_NODE_TOKEN for compute-client authentication"
            );
        }
        tracing::info!(socket = %socket.display(), tcp = %tcp.local_addr()?, "tri-server ready");

        let reaper = self.clone();
        let mut reaper_shutdown = shutdown_rx.clone();
        let reaper_handle = tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(2));
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        if let Err(error) = reaper.reap_expired() {
                            tracing::warn!(%error, "failed to reap expired task leases");
                        }
                    }
                    _ = reaper_shutdown.changed() => break,
                }
            }
        });

        let unix_limit = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_UNIX_CONNECTIONS));
        let tcp_limit = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_TCP_CONNECTIONS));

        let unix_server = self.clone();
        let mut unix_shutdown = shutdown_rx.clone();
        let unix_handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = unix_shutdown.changed() => break,
                    accepted = unix.accept() => match accepted {
                        Ok((stream, _)) => {
                            let permit = match unix_limit.clone().try_acquire_owned() {
                                Ok(permit) => permit,
                                Err(_) => {
                                    tracing::warn!("Unix connection limit reached; dropping connection");
                                    continue;
                                }
                            };
                            let server = unix_server.clone();
                            let peer_uid = match stream.peer_cred() {
                                Ok(cred) => cred.uid(),
                                Err(error) => {
                                    tracing::warn!(%error, "failed to read Unix peer credentials");
                                    continue;
                                }
                            };
                            tokio::spawn(async move {
                                let _permit = permit;
                                if let Err(error) =
                                    handle_stream(server, stream, PeerKind::Unix(peer_uid), None).await
                                {
                                    tracing::warn!(uid = peer_uid, %error, "Unix request failed");
                                }
                            });
                        }
                        Err(error) => tracing::error!(%error, "Unix accept failed"),
                    }
                }
            }
        });

        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    tracing::info!("received SIGINT; shutting down tri-server");
                    break;
                }
                _ = sigterm.recv() => {
                    tracing::info!("received SIGTERM; shutting down tri-server");
                    break;
                }
                accepted = tcp.accept() => match accepted {
                    Ok((stream, peer)) => {
                        let permit = match tcp_limit.clone().try_acquire_owned() {
                            Ok(permit) => permit,
                            Err(_) => {
                                tracing::warn!(%peer, "TCP connection limit reached; dropping connection");
                                continue;
                            }
                        };
                        let server = self.clone();
                        let node_token = node_token.clone();
                        tokio::spawn(async move {
                            let _permit = permit;
                            if let Err(error) =
                                handle_stream(server, stream, PeerKind::Tcp, node_token).await
                            {
                                tracing::warn!(%peer, %error, "TCP request failed");
                            }
                        });
                    }
                    Err(error) => {
                        tracing::error!(%error, "TCP accept failed");
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    }
                }
            }
        }

        let _ = shutdown_tx.send(true);
        let _ = unix_handle.await;
        let _ = reaper_handle.await;
        if let Some(handle) = outbox_handle {
            let _ = handle.await;
        }
        let _ = tokio::fs::remove_file(&socket).await;
        tracing::info!("tri-server stopped cleanly");
        Ok(())
    }

    pub fn authenticate_unix_uid(&self, uid: u32) -> Result<Caller> {
        let username = crate::resolve_uid_username(uid)?;
        if uid == 0 {
            return Ok(Caller::User {
                username,
                uid: 0,
                role: UserRole::Admin,
            });
        }
        if let Some(user) = self.store.get_user(&username)? {
            anyhow::ensure!(
                user.enabled,
                "user {username:?} is disabled; contact an administrator"
            );
            return Ok(Caller::User {
                username,
                uid,
                role: user.role,
            });
        }
        if !self.store.has_users()? && uid == unsafe { libc::geteuid() } {
            return Ok(Caller::User {
                username,
                uid,
                role: UserRole::Admin,
            });
        }
        anyhow::bail!(
            "user {username:?} is not registered; ask an administrator to run 'tri user add {username}'"
        )
    }

    pub fn server_capabilities(&self, has_node_token: bool) -> Vec<String> {
        let mut caps = capabilities();
        if self.notifications_enabled {
            caps.push("smtp_notifications".into());
        }
        if has_node_token {
            caps.push("tcp_auth_token".into());
        }
        caps
    }

    pub fn handle(&self, request: Request) -> Result<Response> {
        self.handle_as(&Caller::Internal, request)
    }

    pub fn handle_as(&self, caller: &Caller, request: Request) -> Result<Response> {
        let is_node_rpc = matches!(
            request,
            Request::Register { .. }
                | Request::Reconcile { .. }
                | Request::Heartbeat { .. }
                | Request::Poll { .. }
                | Request::Complete { .. }
        );
        if !matches!(request, Request::Hello { .. }) {
            if is_node_rpc {
                anyhow::ensure!(
                    matches!(caller, Caller::Node | Caller::Internal),
                    "permission denied: node RPC is only allowed for compute clients"
                );
            } else {
                anyhow::ensure!(
                    !matches!(caller, Caller::Node),
                    "permission denied: CLI requests require the server Unix socket"
                );
            }
        }

        match request {
            Request::Hello {
                protocol_version, ..
            } => {
                anyhow::ensure!(
                    protocol_version == PROTOCOL_VERSION,
                    "protocol version mismatch: client={protocol_version}, server={PROTOCOL_VERSION}"
                );
                Ok(Response::Hello {
                    protocol_version: PROTOCOL_VERSION,
                    capabilities: self.server_capabilities(false),
                })
            }
            Request::Submit {
                request_id,
                mut spec,
            } => {
                if let Caller::User { uid: 0, .. } = caller {
                    anyhow::bail!("root cannot submit compute tasks; run as a non-root user");
                }
                let owner = caller.username();
                if let Some(username) = owner {
                    let user = self.store.get_user(username)?;
                    let has_email = user
                        .as_ref()
                        .and_then(|u| u.email.as_deref())
                        .is_some_and(|e| !e.trim().is_empty());
                    match &spec.mail_events {
                        Some(events) if !events.is_empty() => {
                            let normalized = crate::model::normalize_mail_events(events)?;
                            if !normalized.is_empty() {
                                anyhow::ensure!(
                                    has_email,
                                    "mail notifications requested, but user {username:?} has no email configured; run 'tri user set-email <EMAIL>'"
                                );
                            }
                            spec.mail_events = Some(normalized);
                        }
                        Some(_) => {
                            spec.mail_events = Some(Vec::new());
                        }
                        None => {
                            let inherited = if has_email {
                                user.map(|u| u.default_mail_events).unwrap_or_default()
                            } else {
                                Vec::new()
                            };
                            spec.mail_events = Some(inherited);
                        }
                    }
                }
                let (task, created) =
                    self.store
                        .submit_with_receipt_for_owner(owner, request_id.as_deref(), spec)?;
                Ok(Response::Submitted { task, created })
            }
            Request::List {
                state,
                owner,
                mine,
                active_only,
                limit,
            } => {
                anyhow::ensure!(
                    !(mine && owner.is_some()),
                    "cannot specify both mine and owner filters"
                );
                let effective_owner = if mine {
                    let username = caller
                        .username()
                        .context("no user identity available for mine filter")?;
                    Some(username)
                } else {
                    owner.as_deref()
                };
                let tasks = self
                    .store
                    .list_filtered(state.as_deref(), effective_owner, active_only, limit)?
                    .into_iter()
                    .map(|task| task.redacted_for_viewer(caller.username(), caller.is_admin()))
                    .collect();
                Ok(Response::Tasks(tasks))
            }
            Request::Get { id } => match self.store.get(id)? {
                Some(task) => Ok(Response::Task(
                    task.redacted_for_viewer(caller.username(), caller.is_admin()),
                )),
                None => Ok(Response::Error(ApiError::not_found(format!(
                    "task {id} does not exist"
                )))),
            },
            Request::History { id } => {
                let mut history = self.store.history(id)?;
                history.attempts = history
                    .attempts
                    .into_iter()
                    .map(|task| task.redacted_for_viewer(caller.username(), caller.is_admin()))
                    .collect();
                Ok(Response::History(history))
            }
            Request::ConfirmStopped {
                id,
                attempt,
                reason,
                retry,
            } => {
                anyhow::ensure!(
                    caller.is_admin(),
                    "permission denied: administrator role required"
                );
                let task = self.store.confirm_stopped(id, attempt, &reason, retry)?;
                if !retry {
                    let event_kind = if task.state == TaskState::Cancel {
                        "cancel"
                    } else {
                        "fail"
                    };
                    if let Err(error) = self.notify_task_event(&task, event_kind) {
                        tracing::warn!(task = task.id, %error, "failed to enqueue notification");
                    }
                }
                Ok(Response::Task(task))
            }
            Request::GetExternal { external_id } => match self.store.get_external(&external_id)? {
                Some(task) => Ok(Response::Task(
                    task.redacted_for_viewer(caller.username(), caller.is_admin()),
                )),
                None => Ok(Response::Error(ApiError::not_found(format!(
                    "external_id {external_id:?} does not exist"
                )))),
            },
            Request::Cancel { id } => {
                let Some(existing) = self.store.get(id)? else {
                    return Ok(Response::Error(ApiError::not_found(format!(
                        "task {id} does not exist"
                    ))));
                };
                if !caller.is_admin() {
                    anyhow::ensure!(
                        existing.owner.as_deref() == caller.username(),
                        "permission denied: you can only cancel your own tasks"
                    );
                }
                let was_confirmed = existing.cancel_confirmed;
                match self.store.cancel(id)? {
                    // A running process still owns its allocation until it reports
                    // completion.  The node will see the `cancel` state on its
                    // next heartbeat and terminate the process.
                    Some(task) => {
                        if !was_confirmed
                            && task.cancel_confirmed
                            && let Err(error) = self.notify_task_event(&task, "cancel")
                        {
                            tracing::warn!(task = task.id, %error, "failed to enqueue cancel notification");
                        }
                        Ok(Response::Task(task))
                    }
                    None => Ok(Response::Error(ApiError::not_found(format!(
                        "task {id} does not exist"
                    )))),
                }
            }
            Request::Nodes => {
                let nodes: Vec<NodeInfo> = self
                    .nodes
                    .lock()
                    .expect("nodes mutex poisoned")
                    .values()
                    .cloned()
                    .collect();
                let tasks = self.store.list_active()?;
                Ok(Response::Nodes(
                    nodes
                        .into_iter()
                        .map(|mut node| {
                            let allocation = NodeAllocation::from_tasks(&tasks, &node.name);
                            node.quarantined = tasks.iter().any(|task| {
                                task.node.as_deref() == Some(&node.name) && task.recovery_pending
                            });
                            node.cpu_used = allocation.cpus.len() as u32;
                            node.gpu_used = allocation.gpus.len() as u32;
                            node.memory_used = allocation.memory;
                            node.running_tasks = allocation.tasks;
                            node
                        })
                        .collect(),
                ))
            }
            Request::Clean { older_than_seconds } => {
                anyhow::ensure!(
                    caller.is_admin(),
                    "permission denied: administrator role required"
                );
                Ok(Response::Cleaned {
                    removed: self.store.clean(older_than_seconds)?,
                })
            }
            Request::UserWhoami => match caller {
                Caller::User { username, role, .. } => {
                    if let Some(user) = self.store.get_user(username)? {
                        Ok(Response::User(user))
                    } else {
                        let now = crate::now_string();
                        Ok(Response::User(UserInfo {
                            username: username.clone(),
                            role: *role,
                            email: None,
                            default_mail_events: Vec::new(),
                            enabled: true,
                            created_at: now.clone(),
                            updated_at: now,
                        }))
                    }
                }
                Caller::Internal => anyhow::bail!("no user identity on internal caller"),
                Caller::Node => unreachable!(),
            },
            Request::UserUpdateSelf {
                email,
                clear_email,
                default_mail_events,
            } => {
                let Caller::User { username, uid, .. } = caller else {
                    anyhow::bail!("no user identity to update");
                };
                anyhow::ensure!(
                    *uid != 0,
                    "root does not have a task user profile; use --user <USERNAME> as administrator"
                );
                anyhow::ensure!(
                    !(clear_email && email.is_some()),
                    "cannot specify both email and clear_email"
                );
                let validated_email = email
                    .as_deref()
                    .map(|raw| validate_email(raw, &self.allowed_mail_domains))
                    .transpose()?;
                // In single-user compatibility mode, bootstrap the caller's row on first self-update.
                if self.store.get_user(username)?.is_none() && !self.store.has_users()? {
                    self.store.add_user(username, UserRole::Admin, None, &[])?;
                }
                let updated = self.store.update_user_self(
                    username,
                    validated_email.as_deref(),
                    clear_email,
                    default_mail_events.as_deref(),
                )?;
                Ok(Response::User(updated))
            }
            Request::UserList => {
                anyhow::ensure!(
                    caller.is_admin(),
                    "permission denied: administrator role required"
                );
                Ok(Response::Users(self.store.list_users()?))
            }
            Request::UserAdd {
                username,
                role,
                email,
                default_mail_events,
            } => {
                anyhow::ensure!(
                    caller.is_admin(),
                    "permission denied: administrator role required"
                );
                // Prevent a single-user compatibility admin from locking themselves out
                // if they add another user before registering themselves.
                if let Caller::User {
                    username: caller_name,
                    uid,
                    ..
                } = caller
                    && *uid != 0
                    && !self.store.has_users()?
                    && caller_name != &username
                {
                    self.store
                        .add_user(caller_name, UserRole::Admin, None, &[])?;
                }
                let validated_email = email
                    .as_deref()
                    .map(|raw| validate_email(raw, &self.allowed_mail_domains))
                    .transpose()?;
                let created = self.store.add_user(
                    &username,
                    role,
                    validated_email.as_deref(),
                    &default_mail_events,
                )?;
                Ok(Response::User(created))
            }
            Request::UserSetRole { username, role } => {
                anyhow::ensure!(
                    caller.is_admin(),
                    "permission denied: administrator role required"
                );
                Ok(Response::User(self.store.set_user_role(&username, role)?))
            }
            Request::UserSetEmail { username, email } => {
                anyhow::ensure!(
                    caller.is_admin(),
                    "permission denied: administrator role required"
                );
                let validated_email = email
                    .as_deref()
                    .map(|raw| validate_email(raw, &self.allowed_mail_domains))
                    .transpose()?;
                Ok(Response::User(
                    self.store
                        .set_user_email(&username, validated_email.as_deref())?,
                ))
            }
            Request::UserSetMailEvents {
                username,
                default_mail_events,
            } => {
                anyhow::ensure!(
                    caller.is_admin(),
                    "permission denied: administrator role required"
                );
                Ok(Response::User(
                    self.store
                        .set_user_mail_events(&username, &default_mail_events)?,
                ))
            }
            Request::UserSetEnabled { username, enabled } => {
                anyhow::ensure!(
                    caller.is_admin(),
                    "permission denied: administrator role required"
                );
                Ok(Response::User(
                    self.store.set_user_enabled(&username, enabled)?,
                ))
            }
            Request::UserTestMail { .. } => {
                anyhow::ensure!(
                    caller.is_admin(),
                    "permission denied: administrator role required"
                );
                anyhow::bail!(
                    "test mail requires an active async server stream with SMTP configured"
                )
            }
            Request::Register { node } => {
                self.register(node);
                Ok(Response::Ok)
            }
            Request::Reconcile { node, units } => {
                let (adopt, stop) = self.reconcile(&node, &units)?;
                Ok(Response::Reconciled { adopt, stop })
            }
            Request::Heartbeat { heartbeat } => {
                let cancel = self.heartbeat(heartbeat)?;
                Ok(Response::Heartbeat { cancel })
            }
            Request::Poll { node } => Ok(Response::Assignment(self.poll(&node)?)),
            Request::Complete { result } => {
                if matches!(caller, Caller::Node) {
                    anyhow::ensure!(
                        result
                            .node
                            .as_deref()
                            .is_some_and(|node| !node.trim().is_empty()),
                        "completion report must include node name"
                    );
                }
                self.complete(&result)?;
                Ok(Response::Ok)
            }
        }
    }

    async fn handle_test_mail(
        &self,
        caller: &Caller,
        recipient: Option<String>,
    ) -> Result<Response> {
        anyhow::ensure!(
            !matches!(caller, Caller::Node),
            "permission denied: CLI requests require the server Unix socket"
        );
        anyhow::ensure!(
            caller.is_admin(),
            "permission denied: administrator role required"
        );
        let Some(mailer) = &self.mailer else {
            anyhow::bail!(
                "SMTP is not configured; set TRI_SMTP_HOST and TRI_SMTP_FROM on tri-server"
            );
        };
        let target = if let Some(raw) = recipient {
            validate_email(&raw, &self.allowed_mail_domains)?
        } else if let Some(username) = caller.username()
            && let Some(user) = self.store.get_user(username)?
            && let Some(email) = user.email
        {
            email
        } else if let Some(first_admin) = self.admin_emails.first() {
            first_admin.clone()
        } else {
            anyhow::bail!(
                "no recipient specified and caller has no email configured; pass --to <EMAIL>"
            );
        };
        mailer
            .send(
                &target,
                "[TriQueue] SMTP test notification",
                "This is a test email from TriQueue confirming that SMTP delivery works.\n",
            )
            .await?;
        Ok(Response::Message(format!("test email sent to {target}")))
    }

    fn notify_task_event(&self, task: &Task, event_kind: &str) -> Result<()> {
        if !self.notifications_enabled {
            return Ok(());
        }
        let subscribed = task
            .spec
            .mail_events
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .any(|event| event == event_kind);
        if !subscribed {
            return Ok(());
        }
        let Some(owner) = task.owner.as_deref() else {
            return Ok(());
        };
        let Some(email) = self.store.get_user(owner)?.and_then(|u| u.email) else {
            return Ok(());
        };
        let (subject, body) = format_task_email(task, event_kind);
        let dedup_key = format!(
            "task:{}:attempt:{}:event:{event_kind}:{email}",
            task.id, task.attempt
        );
        self.store.enqueue_notification(
            &dedup_key,
            Some(task.id),
            task.node.as_deref(),
            event_kind,
            &email,
            &subject,
            &body,
        )?;
        Ok(())
    }

    fn notify_quarantine(&self, expired: &[Task]) -> Result<()> {
        if !self.notifications_enabled || expired.is_empty() {
            return Ok(());
        }
        let mut recipients = BTreeSet::new();
        for email in self.store.admin_emails()? {
            recipients.insert(email);
        }
        for email in self.admin_emails.iter() {
            recipients.insert(email.clone());
        }
        if recipients.is_empty() {
            return Ok(());
        }
        for task in expired {
            let (subject, body) = format_quarantine_email(task);
            for recipient in &recipients {
                let dedup_key = format!(
                    "quarantine:task:{}:attempt:{}:{recipient}",
                    task.id, task.attempt
                );
                self.store.enqueue_notification(
                    &dedup_key,
                    Some(task.id),
                    task.node.as_deref(),
                    "quarantine",
                    recipient,
                    &subject,
                    &body,
                )?;
            }
        }
        Ok(())
    }

    fn register(&self, node: NodeRegistration) {
        let mut nodes = self.nodes.lock().expect("nodes mutex poisoned");
        if let Some(existing) = nodes.get_mut(&node.name) {
            existing.address = node.address;
            existing.cpu_total = node.cpu_total;
            existing.memory_bytes = node.memory_bytes;
            existing.gpu_total = node.gpu_total;
            existing.scratch = node.scratch;
            existing.capabilities = node.capabilities;
            existing.online = true;
            existing.last_seen = crate::now_string();
        } else {
            nodes.insert(
                node.name.clone(),
                NodeInfo {
                    name: node.name,
                    address: node.address,
                    cpu_total: node.cpu_total,
                    memory_bytes: node.memory_bytes,
                    gpu_total: node.gpu_total,
                    scratch: node.scratch,
                    online: true,
                    quarantined: false,
                    last_seen: crate::now_string(),
                    cpu_used: 0,
                    memory_used: 0,
                    gpu_used: 0,
                    running_tasks: Vec::new(),
                    capabilities: node.capabilities,
                },
            );
        }
    }

    fn heartbeat(&self, heartbeat: NodeHeartbeat) -> Result<Vec<TaskId>> {
        {
            let mut nodes = self.nodes.lock().expect("nodes mutex poisoned");
            if let Some(node) = nodes.get_mut(&heartbeat.name) {
                node.online = true;
                node.last_seen = crate::now_string();
            }
        }
        let leases: Vec<(TaskId, &str)> = heartbeat
            .running_tasks
            .iter()
            .filter_map(|running| {
                running
                    .lease_id
                    .as_deref()
                    .map(|lease_id| (running.id, lease_id))
            })
            .collect();
        let (cancelled, expired) = self.store.renew_leases_batch(&heartbeat.name, &leases)?;
        if let Err(error) = self.notify_quarantine(&expired) {
            tracing::warn!(%error, "failed to enqueue quarantine notifications");
        }
        Ok(cancelled)
    }

    fn reconcile(
        &self,
        node_name: &str,
        units: &[crate::model::ObservedUnit],
    ) -> Result<(Vec<crate::model::Task>, Vec<String>)> {
        let mut adopt = Vec::new();
        let mut stop = Vec::new();
        for unit in units {
            let Some(task) = self.store.get(unit.task_id)? else {
                stop.push(unit.unit.clone());
                continue;
            };
            let matches_current_attempt = task.node.as_deref() == Some(node_name)
                && task.attempt == unit.attempt
                && task.lease_id.is_some()
                && matches!(
                    task.state,
                    TaskState::Run | TaskState::Unknown | TaskState::Cancel
                );
            if matches_current_attempt {
                adopt.push(task);
            } else {
                tracing::warn!(
                    task = task.id,
                    unit = %unit.unit,
                    state = %task.state,
                    current_attempt = task.attempt,
                    observed_attempt = unit.attempt,
                    "reconciliation rejected obsolete task unit"
                );
                stop.push(unit.unit.clone());
            }
        }
        Ok((adopt, stop))
    }

    fn poll(&self, node_name: &str) -> Result<Option<crate::model::TaskAssignment>> {
        let mut nodes = self.nodes.lock().expect("nodes mutex poisoned");
        let Some(node) = nodes.get_mut(node_name) else {
            return Ok(None);
        };
        if !node.online {
            return Ok(None);
        }
        let expired = self.store.reap_expired(crate::now_seconds())?;
        if let Err(error) = self.notify_quarantine(&expired) {
            tracing::warn!(%error, "failed to enqueue quarantine notifications");
        }
        let active_tasks = self.store.list_active()?;
        if active_tasks
            .iter()
            .any(|task| task.node.as_deref() == Some(node_name) && task.recovery_pending)
        {
            return Ok(None);
        }
        let tasks = active_tasks
            .iter()
            .filter(|task| task.state == TaskState::Wait);
        let allocation = NodeAllocation::from_tasks(&active_tasks, node_name);
        let occupied_cpus = &allocation.cpus;
        let occupied_gpus = &allocation.gpus;
        let occupied_memory = allocation.memory;
        for task in tasks {
            if task
                .spec
                .requested_node
                .as_deref()
                .is_some_and(|name| name != node_name)
            {
                continue;
            }
            if !node_supports_owner(node, task.owner.as_deref()) {
                continue;
            }
            match self.store.dependency_status(task)? {
                DependencyStatus::Ready => {}
                DependencyStatus::Waiting => continue,
                DependencyStatus::Blocked(reason) => {
                    if let Some(blocked) = self.store.block(task.id, &reason)?
                        && let Err(error) = self.notify_task_event(&blocked, "fail")
                    {
                        tracing::warn!(task = blocked.id, %error, "failed to enqueue blocked notification");
                    }
                    continue;
                }
            }
            let available_cpu = node.cpu_total.saturating_sub(occupied_cpus.len() as u32);
            let available_mem = node.memory_bytes.saturating_sub(occupied_memory);
            let available_gpus = node.gpu_total.saturating_sub(occupied_gpus.len() as u32);
            if task.spec.requested_cpu > available_cpu
                || task.spec.requested_mem_bytes > available_mem
                || task.spec.requested_gpus > available_gpus
            {
                continue;
            }
            let Some(cpus) =
                first_free_range(node.cpu_total, task.spec.requested_cpu, occupied_cpus)
            else {
                continue;
            };
            let Some(gpus) =
                first_free_range(node.gpu_total, task.spec.requested_gpus, occupied_gpus)
            else {
                continue;
            };
            if let Some(task) = self.store.claim(task.id, node_name, &cpus, &gpus)? {
                if let Err(error) = self.notify_task_event(&task, "begin") {
                    tracing::warn!(task = task.id, %error, "failed to enqueue begin notification");
                }
                return Ok(Some(crate::model::TaskAssignment { task, cpus, gpus }));
            }
        }
        Ok(None)
    }

    fn complete(&self, result: &crate::model::TaskResult) -> Result<()> {
        let (task, changed) = self.store.complete_with_changed(result)?;
        if changed && let Some(task) = task {
            let event_kind = match task.state {
                TaskState::Done => Some("end"),
                TaskState::Cancel => Some("cancel"),
                TaskState::Fail | TaskState::TimedOut | TaskState::Lost | TaskState::Blocked => {
                    Some("fail")
                }
                _ => None,
            };
            if let Some(kind) = event_kind
                && let Err(error) = self.notify_task_event(&task, kind)
            {
                tracing::warn!(task = task.id, %error, "failed to enqueue completion notification");
            }
        }
        Ok(())
    }

    fn reap_expired(&self) -> Result<()> {
        let expired = self.store.reap_expired(crate::now_seconds())?;
        if let Err(error) = self.notify_quarantine(&expired) {
            tracing::warn!(%error, "failed to enqueue quarantine notifications");
        }
        let now = crate::now_seconds();
        let mut nodes = self.nodes.lock().expect("nodes mutex poisoned");
        for node in nodes.values_mut() {
            let last_seen = node.last_seen.parse::<u64>().unwrap_or(0);
            node.online = now.saturating_sub(last_seen) <= LEASE_SECONDS;
        }
        Ok(())
    }
}

fn node_supports_owner(node: &NodeInfo, owner: Option<&str>) -> bool {
    let Some(owner) = owner else {
        return true;
    };
    let has_user_policy = node.capabilities.iter().any(|cap| {
        cap.starts_with("task_user:")
            || cap.starts_with("allow_user:")
            || cap.starts_with("allow_group:")
            || cap.starts_with("allow_group_resolved:")
    });
    if !has_user_policy {
        return true;
    }
    let task_user_cap = format!("task_user:{owner}");
    let allow_user_cap = format!("allow_user:{owner}");
    if node
        .capabilities
        .iter()
        .any(|cap| cap == &task_user_cap || cap == &allow_user_cap)
    {
        return true;
    }
    // If the node advertised `allow_group:<name>` without `allow_group_resolved:<name>`,
    // group membership could not be pre-resolved (e.g. external LDAP/NSS), so fall back
    // to node-side verification. When `allow_group_resolved:<name>` is present, the
    // expanded `allow_user:*` list is authoritative.
    node.capabilities.iter().any(|cap| {
        if let Some(group) = cap.strip_prefix("allow_group:") {
            let resolved_marker = format!("allow_group_resolved:{group}");
            !node.capabilities.iter().any(|c| c == &resolved_marker)
        } else {
            false
        }
    })
}

/// One reservation snapshot powers both admission and node display.
#[derive(Default)]
struct NodeAllocation {
    cpus: std::collections::BTreeSet<u32>,
    gpus: std::collections::BTreeSet<u32>,
    memory: u64,
    tasks: Vec<TaskId>,
}

impl NodeAllocation {
    fn from_tasks(tasks: &[Task], node_name: &str) -> Self {
        let mut result = Self::default();
        for task in tasks
            .iter()
            .filter(|task| task.node.as_deref() == Some(node_name) && task.reserves_resources())
        {
            if let Some(cpus) = task.assigned_cpus.as_deref()
                && let Ok(parsed) = crate::resources::parse_set(cpus)
            {
                result.cpus.extend(parsed);
            }
            if let Some(gpus) = task.assigned_gpus.as_deref()
                && let Ok(parsed) = crate::resources::parse_set(gpus)
            {
                result.gpus.extend(parsed);
            }
            result.memory = result.memory.saturating_add(task.spec.requested_mem_bytes);
            result.tasks.push(task.id);
        }
        result
    }
}

fn first_free_range(
    total: u32,
    requested: u32,
    occupied: &std::collections::BTreeSet<u32>,
) -> Option<String> {
    if requested == 0 {
        return Some(String::new());
    }
    let last_start = total.checked_sub(requested)?;
    for start in 0..=last_start {
        let end = start + requested - 1;
        if (start..=end).all(|index| !occupied.contains(&index)) {
            return Some(format!("{start}-{end}"));
        }
    }
    let free: Vec<_> = (0..total)
        .filter(|index| !occupied.contains(index))
        .take(requested as usize)
        .map(|index| index.to_string())
        .collect();
    (free.len() == requested as usize).then(|| free.join(","))
}

#[cfg(test)]
#[allow(clippy::items_after_test_module)]
mod tests {
    use super::*;
    use crate::model::{NodeRegistration, TaskResult, TaskSpec};
    use crate::protocol::{Request, Response};
    use std::path::PathBuf;

    fn spec(name: &str, cpu: u32) -> TaskSpec {
        TaskSpec {
            name: name.into(),
            command: vec!["true".into()],
            external_id: None,
            timeout_seconds: None,
            requested_cpu: cpu,
            requested_mem_bytes: 0,
            requested_gpus: 0,
            scratch_cwd: false,
            requested_node: Some("fed1".into()),
            cwd: None,
            env: Vec::new(),
            output_path: None,
            error_path: None,
            depends_on: Vec::new(),
            max_attempts: 1,
            mail_events: None,
        }
    }

    #[test]
    fn reuses_the_actual_free_cpu_range() {
        let root = std::env::temp_dir().join(format!("tri-server-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let store = Store::open(&root.join("tri.db"), &root.join("data")).unwrap();
        let server = Server::new(store);
        server
            .handle(Request::Register {
                node: NodeRegistration {
                    name: "fed1".into(),
                    address: "local".into(),
                    cpu_total: 4,
                    memory_bytes: 4 << 30,
                    gpu_total: 0,
                    scratch: PathBuf::from("/tmp").to_string_lossy().into_owned(),
                    gpu_devices: Vec::new(),
                    capabilities: Vec::new(),
                },
            })
            .unwrap();
        let ids = ["a", "b", "c"]
            .into_iter()
            .map(|name| {
                match server
                    .handle(Request::Submit {
                        request_id: None,
                        spec: spec(name, 2),
                    })
                    .unwrap()
                {
                    Response::Submitted { task, .. } => task.id,
                    response => panic!("unexpected response: {response:?}"),
                }
            })
            .collect::<Vec<_>>();
        let first = match server
            .handle(Request::Poll {
                node: "fed1".into(),
            })
            .unwrap()
        {
            Response::Assignment(Some(assignment)) => assignment,
            response => panic!("unexpected response: {response:?}"),
        };
        let second = match server
            .handle(Request::Poll {
                node: "fed1".into(),
            })
            .unwrap()
        {
            Response::Assignment(Some(assignment)) => assignment,
            response => panic!("unexpected response: {response:?}"),
        };
        assert_eq!(first.cpus, "0-1");
        assert_eq!(second.cpus, "2-3");
        server
            .handle(Request::Complete {
                result: TaskResult {
                    id: ids[0],
                    node: Some("fed1".into()),
                    state: TaskState::Done,
                    exit_code: Some(0),
                    error: None,
                    attempt: 1,
                    lease_id: first.task.lease_id.clone(),
                },
            })
            .unwrap();
        let third = match server
            .handle(Request::Poll {
                node: "fed1".into(),
            })
            .unwrap()
        {
            Response::Assignment(Some(assignment)) => assignment,
            response => panic!("unexpected response: {response:?}"),
        };
        assert_eq!(third.cpus, "0-1");
        let _ = std::fs::remove_dir_all(root);
    }

    fn test_server(name: &str) -> (Server, std::path::PathBuf) {
        let root = std::env::temp_dir().join(format!("tri-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let server = Server::new(Store::open(&root.join("tri.db"), &root.join("data")).unwrap());
        server
            .handle(Request::Register {
                node: NodeRegistration {
                    name: "fed1".into(),
                    address: "local".into(),
                    cpu_total: 24,
                    memory_bytes: 31 << 30,
                    gpu_total: 2,
                    scratch: root.to_string_lossy().into(),
                    gpu_devices: vec![],
                    capabilities: vec![],
                },
            })
            .unwrap();
        (server, root)
    }

    fn submit_resources(server: &Server, name: &str, cpu: u32, memory: u64, gpus: u32) -> Task {
        let mut spec = spec(name, cpu);
        spec.requested_mem_bytes = memory;
        spec.requested_gpus = gpus;
        match server
            .handle(Request::Submit {
                request_id: None,
                spec,
            })
            .unwrap()
        {
            Response::Submitted { task, .. } => task,
            other => panic!("unexpected response: {other:?}"),
        }
    }

    fn poll_assignment(server: &Server) -> Option<crate::model::TaskAssignment> {
        match server
            .handle(Request::Poll {
                node: "fed1".into(),
            })
            .unwrap()
        {
            Response::Assignment(task) => task,
            other => panic!("unexpected response: {other:?}"),
        }
    }

    fn node_view(server: &Server) -> NodeInfo {
        match server.handle(Request::Nodes).unwrap() {
            Response::Nodes(mut nodes) => nodes.remove(0),
            other => panic!("unexpected response: {other:?}"),
        }
    }

    #[test]
    fn fragmented_cpus_are_allocated_without_overlap() {
        let (server, root) = test_server("fragmented");
        server
            .nodes
            .lock()
            .unwrap()
            .get_mut("fed1")
            .unwrap()
            .cpu_total = 6;
        for cpu in [1, 3, 5] {
            let task = submit_resources(&server, "occupied", 1, 1024, 0);
            server
                .store
                .claim(task.id, "fed1", &cpu.to_string(), "")
                .unwrap()
                .unwrap();
        }
        let task = submit_resources(&server, "fragmented", 3, 1024, 0);
        let assignment = poll_assignment(&server).unwrap();
        assert_eq!(assignment.task.id, task.id);
        assert_eq!(assignment.cpus, "0,2,4");
        assert_eq!(
            crate::resources::parse_set(&assignment.cpus).unwrap().len(),
            3
        );
        assert_eq!(node_view(&server).cpu_used, 6);
        submit_resources(&server, "full", 1, 1024, 0);
        assert!(poll_assignment(&server).is_none());
        assert_eq!(first_free_range(6, 2, &[1, 3].into()), Some("4-5".into()));
        assert!(first_free_range(6, 4, &[1, 3, 5].into()).is_none());
        std::fs::remove_dir_all(root).unwrap();
    }

    fn heartbeat_for(task: &Task, node: &str) -> NodeHeartbeat {
        NodeHeartbeat {
            name: node.into(),
            running_tasks: vec![crate::model::RunningTask {
                id: task.id,
                lease_id: task.lease_id.clone(),
            }],
        }
    }

    #[test]
    fn quarantine_survives_restart_and_registration_then_recovers_same_attempt() {
        let (server, root) = test_server("quarantine-restart");
        let first = submit_resources(&server, "uncertain", 2, 1024, 1);
        let claimed = poll_assignment(&server).unwrap().task;
        let mut dependency = spec("dependent", 1);
        dependency.depends_on = vec![first.id];
        let dependent = server.store.submit(dependency).unwrap();
        let mut independent = spec("independent", 1);
        independent.requested_node = None;
        let next = server.store.submit(independent).unwrap();
        server
            .store
            .reap_expired(crate::now_seconds() + 100)
            .unwrap();
        assert!(
            poll_assignment(&server).is_none(),
            "quarantine blocks even spare capacity"
        );
        assert_eq!(
            server.store.dependency_status(&dependent).unwrap(),
            DependencyStatus::Waiting
        );
        assert_eq!(server.store.clean(None).unwrap(), 0);
        drop(server);
        let server = Server::new(Store::open(&root.join("tri.db"), &root.join("data")).unwrap());
        for name in ["fed1", "fed2"] {
            server.register(NodeRegistration {
                name: name.into(),
                address: "local".into(),
                cpu_total: 24,
                memory_bytes: 31 << 30,
                gpu_total: 2,
                scratch: root.to_string_lossy().into(),
                gpu_devices: vec![],
                capabilities: vec![],
            });
        }
        assert!(poll_assignment(&server).is_none());
        let Response::Nodes(nodes) = server.handle(Request::Nodes).unwrap() else {
            panic!()
        };
        let node = nodes.iter().find(|n| n.name == "fed1").unwrap();
        assert!(node.online && node.quarantined);
        assert_eq!(
            (node.cpu_used, node.memory_used, node.gpu_used),
            (2, 1024, 1)
        );
        assert_eq!(server.poll("fed2").unwrap().unwrap().task.id, next.id);
        server.heartbeat(heartbeat_for(&claimed, "fed2")).unwrap();
        assert!(
            server
                .store
                .get(first.id)
                .unwrap()
                .unwrap()
                .recovery_pending
        );
        assert!(server.reconcile("fed1", &[]).unwrap().0.is_empty());
        assert!(
            server
                .store
                .get(first.id)
                .unwrap()
                .unwrap()
                .reserves_resources()
        );
        let (adopt, stop) = server
            .reconcile(
                "fed1",
                &[crate::model::ObservedUnit {
                    unit: format!("tri-task-{}-1", first.id),
                    task_id: first.id,
                    attempt: 1,
                }],
            )
            .unwrap();
        assert_eq!(adopt.len(), 1);
        assert!(stop.is_empty());
        server.heartbeat(heartbeat_for(&claimed, "fed1")).unwrap();
        let recovered = server.store.get(first.id).unwrap().unwrap();
        assert_eq!(recovered.state, TaskState::Run);
        assert_eq!(recovered.lease_id, claimed.lease_id);
        assert!(!recovered.recovery_pending);
        let third = submit_resources(&server, "after-recovery", 1, 1024, 0);
        assert_eq!(poll_assignment(&server).unwrap().task.id, third.id);
        assert_eq!(
            server.store.get(dependent.id).unwrap().unwrap().state,
            TaskState::Wait
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn cancellation_survives_expiry_and_recovery_without_retry() {
        let (server, root) = test_server("cancel-recovery");
        let task = submit_resources(&server, "cancel", 2, 1024, 1);
        let claimed = poll_assignment(&server).unwrap().task;
        server
            .store
            .reap_expired(crate::now_seconds() + 100)
            .unwrap();
        let cancelled = server.store.cancel(task.id).unwrap().unwrap();
        assert_eq!(cancelled.state, TaskState::Cancel);
        assert!(cancelled.recovery_pending);
        assert!(
            server
                .store
                .confirm_stopped(task.id, 1, "fenced", true)
                .is_err()
        );
        assert_eq!(
            server.heartbeat(heartbeat_for(&claimed, "fed1")).unwrap(),
            vec![task.id]
        );
        assert!(
            server
                .store
                .get(task.id)
                .unwrap()
                .unwrap()
                .reserves_resources()
        );
        assert!(!server.store.get(task.id).unwrap().unwrap().cancel_confirmed);
        assert_eq!(server.store.clean(None).unwrap(), 0);
        server
            .store
            .reap_expired(crate::now_seconds() + 100)
            .unwrap();
        let Response::Task(resolved) = server
            .handle(Request::ConfirmStopped {
                id: task.id,
                attempt: 1,
                reason: "node powered off; pending launches disabled".into(),
                retry: false,
            })
            .unwrap()
        else {
            panic!()
        };
        assert!(resolved.cancel_confirmed);
        assert!(!resolved.reserves_resources());
        assert!(!node_view(&server).quarantined);
        let Response::History(history) = server.handle(Request::History { id: task.id }).unwrap()
        else {
            panic!()
        };
        assert_eq!(history.attempts.len(), 1);
        assert_eq!(history.attempts[0].state, TaskState::Cancel);
        assert_eq!(history.events.last().unwrap().kind, "confirmed_stopped");
        assert_eq!(server.store.clean(None).unwrap(), 1);
        let conn = rusqlite::Connection::open(root.join("tri.db")).unwrap();
        for table in ["task_attempts", "task_events"] {
            assert_eq!(
                conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r
                    .get::<_, i64>(0))
                    .unwrap(),
                0
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn default_memory_is_reserved_before_scheduling_another_task() {
        let (server, root) = test_server("default-memory-reservation");
        server
            .nodes
            .lock()
            .unwrap()
            .get_mut("fed1")
            .unwrap()
            .memory_bytes = crate::resources::DEFAULT_MEMORY_BYTES;
        let first = submit_resources(&server, "first", 1, 0, 0);
        submit_resources(&server, "second", 1, 0, 0);
        assert_eq!(
            first.spec.requested_mem_bytes,
            crate::resources::DEFAULT_MEMORY_BYTES
        );
        assert_eq!(poll_assignment(&server).unwrap().task.id, first.id);
        assert_eq!(
            node_view(&server).memory_used,
            crate::resources::DEFAULT_MEMORY_BYTES
        );
        assert!(
            poll_assignment(&server).is_none(),
            "default memory must prevent overcommit"
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn cancel_confirmation_releases_cpu_memory_and_gpu_on_next_poll() {
        let (server, root) = test_server("cancel-release");
        let first = submit_resources(&server, "cancel", 12, 13 << 30, 1);
        let claimed = poll_assignment(&server).unwrap();
        server.handle(Request::Cancel { id: first.id }).unwrap();
        // Even an empty heartbeat must not erase an unacknowledged reservation.
        server
            .handle(Request::Heartbeat {
                heartbeat: NodeHeartbeat {
                    name: "fed1".into(),
                    running_tasks: vec![],
                },
            })
            .unwrap();
        let node = node_view(&server);
        assert_eq!(
            (node.cpu_used, node.memory_used, node.gpu_used),
            (12, 13 << 30, 1)
        );
        assert_eq!(node.running_tasks, vec![first.id]);
        submit_resources(&server, "next-a", 12, 13 << 30, 1);
        submit_resources(&server, "next-b", 12, 13 << 30, 1);
        let second = poll_assignment(&server).unwrap();
        assert_eq!(second.cpus, "12-23");
        assert!(poll_assignment(&server).is_none());
        let mut result = TaskResult {
            id: first.id,
            node: Some("fed1".into()),
            state: TaskState::Cancel,
            exit_code: None,
            error: Some("cancel confirmed by node".into()),
            attempt: claimed.task.attempt,
            lease_id: Some("stale-lease".into()),
        };
        server
            .handle(Request::Complete {
                result: result.clone(),
            })
            .unwrap();
        assert!(poll_assignment(&server).is_none());
        result.lease_id = claimed.task.lease_id;
        server
            .handle(Request::Complete {
                result: result.clone(),
            })
            .unwrap();
        let node = node_view(&server);
        assert_eq!(
            (node.cpu_used, node.memory_used, node.gpu_used),
            (12, 13 << 30, 1)
        );
        assert_eq!(node.running_tasks, vec![second.task.id]);
        let third = poll_assignment(&server).unwrap();
        assert_eq!(third.cpus, "0-11");
        assert_eq!(third.gpus, "0-0");
        // Duplicate completion and stale telemetry cannot subtract a new allocation.
        server.handle(Request::Complete { result }).unwrap();
        server
            .handle(Request::Heartbeat {
                heartbeat: NodeHeartbeat {
                    name: "fed1".into(),
                    running_tasks: vec![],
                },
            })
            .unwrap();
        let node = node_view(&server);
        assert_eq!(
            (node.cpu_used, node.memory_used, node.gpu_used),
            (24, 26 << 30, 2)
        );
        assert_eq!(node.running_tasks, vec![second.task.id, third.task.id]);
        let finished = server.store.get(first.id).unwrap().unwrap();
        assert!(finished.cancel_confirmed);
        assert_eq!(
            finished.completion_reason.as_deref(),
            Some("node_completion")
        );
        assert!(!finished.reserves_resources());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn each_resource_blocks_admission_until_cancel_is_confirmed() {
        // Independently make CPU, memory, and GPU the limiting resource.
        for (index, (cpu, memory, gpu)) in [(24, 0, 0), (1, 31 << 30, 0), (1, 0, 2)]
            .into_iter()
            .enumerate()
        {
            let (server, root) = test_server(&format!("cancel-limits-{index}"));
            let first = submit_resources(&server, "cancel", cpu, memory, gpu);
            let claimed = poll_assignment(&server).unwrap();
            server.handle(Request::Cancel { id: first.id }).unwrap();
            submit_resources(&server, "next", cpu, memory, gpu);
            assert!(poll_assignment(&server).is_none());
            server
                .handle(Request::Complete {
                    result: TaskResult {
                        id: first.id,
                        node: Some("fed1".into()),
                        state: TaskState::Cancel,
                        exit_code: None,
                        error: None,
                        attempt: claimed.task.attempt,
                        lease_id: claimed.task.lease_id,
                    },
                })
                .unwrap();
            assert!(poll_assignment(&server).is_some());
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn queued_cancel_and_all_execution_terminal_states_release_capacity() {
        let (server, root) = test_server("terminal-capacity");
        let queued = submit_resources(&server, "queued", 24, 31 << 30, 2);
        let Response::Task(cancelled) = server.handle(Request::Cancel { id: queued.id }).unwrap()
        else {
            panic!()
        };
        assert!(cancelled.cancel_confirmed);
        assert_eq!(
            cancelled.completion_reason.as_deref(),
            Some("cancelled_before_start")
        );
        assert_eq!(node_view(&server).cpu_used, 0);
        for state in [TaskState::Done, TaskState::Fail, TaskState::TimedOut] {
            submit_resources(&server, state.as_str(), 24, 31 << 30, 2);
            let claimed = poll_assignment(&server).unwrap();
            assert_eq!(node_view(&server).cpu_used, 24);
            let mut result = TaskResult {
                id: claimed.task.id,
                node: Some("fed1".into()),
                state: TaskState::Run,
                exit_code: None,
                error: None,
                attempt: claimed.task.attempt,
                lease_id: claimed.task.lease_id,
            };
            assert!(
                server
                    .handle(Request::Complete {
                        result: result.clone()
                    })
                    .is_err()
            );
            assert_eq!(node_view(&server).cpu_used, 24);
            result.state = state;
            server.handle(Request::Complete { result }).unwrap();
            let node = node_view(&server);
            assert_eq!((node.cpu_used, node.memory_used, node.gpu_used), (0, 0, 0));
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn historical_cancel_does_not_reserve_resources_after_restart() {
        let (server, root) = test_server("legacy-cancel");
        let first = submit_resources(&server, "legacy", 24, 31 << 30, 2);
        poll_assignment(&server).unwrap();
        // Simulate the old schema and a closed cancellation without stop evidence.
        drop(server);
        let conn = rusqlite::Connection::open(root.join("tri.db")).unwrap();
        conn.execute("UPDATE tasks SET state='cancel', finished_at='1', lease_id=NULL, lease_expires_at=NULL WHERE id=?1", [first.id]).unwrap();
        conn.execute_batch("DROP TRIGGER task_changed; DROP TRIGGER task_submitted; DROP TRIGGER task_deleted; DROP TABLE task_attempts; DROP TABLE task_events; ALTER TABLE tasks DROP COLUMN recovery_pending; ALTER TABLE tasks DROP COLUMN cancel_confirmed; ALTER TABLE tasks DROP COLUMN completion_reason;").unwrap();
        drop(conn);
        let server = Server::new(Store::open(&root.join("tri.db"), &root.join("data")).unwrap());
        server.register(NodeRegistration {
            name: "fed1".into(),
            address: "local".into(),
            cpu_total: 24,
            memory_bytes: 31 << 30,
            gpu_total: 2,
            scratch: root.to_string_lossy().into(),
            gpu_devices: vec![],
            capabilities: vec![],
        });
        let old = server.store.get(first.id).unwrap().unwrap();
        assert!(!old.cancel_confirmed);
        assert!(old.completion_reason.is_none());
        let history = server.store.history(first.id).unwrap();
        assert_eq!(history.attempts.len(), 1);
        assert_eq!(history.events.len(), 1);
        assert_eq!(history.events[0].kind, "baseline");
        assert!(!history.attempts[0].cancel_confirmed);
        assert_eq!(node_view(&server).cpu_used, 0);
        submit_resources(&server, "new-a", 12, 13 << 30, 1);
        submit_resources(&server, "new-b", 12, 13 << 30, 1);
        assert_eq!(poll_assignment(&server).unwrap().cpus, "0-11");
        assert_eq!(poll_assignment(&server).unwrap().cpus, "12-23");
        assert_eq!(node_view(&server).cpu_used, 24);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn hello_auth_error_is_propagated_and_oversized_requests_rejected() {
        let (server, root) = test_server("stream-auth");
        let (client_stream, server_stream) = tokio::io::duplex(4096);
        let server_task = tokio::spawn(handle_stream(
            server.clone(),
            server_stream,
            PeerKind::Tcp,
            Some("secret-token".into()),
        ));
        let err = crate::client::exchange(
            client_stream,
            &Request::Poll {
                node: "fed1".into(),
            },
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("authentication failed"),
            "expected auth error, got: {err}"
        );
        server_task.await.unwrap().unwrap();

        // Disabled TCP auth allows node RPCs even if client sends an arbitrary token,
        // while rejecting CLI RPCs over TCP.
        let (client_stream, server_stream) = tokio::io::duplex(4096);
        let server_task = tokio::spawn(handle_stream(
            server.clone(),
            server_stream,
            PeerKind::Tcp,
            None,
        ));
        let (mut reader, mut writer) = tokio::io::split(client_stream);
        writer
            .write_all(
                format!(
                    "{}\n{}\n{}\n",
                    serde_json::to_string(&Request::Hello {
                        protocol_version: PROTOCOL_VERSION,
                        auth_token: Some("ignored".into()),
                    })
                    .unwrap(),
                    serde_json::to_string(&Request::Poll {
                        node: "fed1".into(),
                    })
                    .unwrap(),
                    serde_json::to_string(&Request::Nodes).unwrap()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        writer.flush().await.unwrap();
        let mut buf_reader = BufReader::new(&mut reader);
        let mut line = String::new();
        buf_reader.read_line(&mut line).await.unwrap();
        assert!(matches!(
            serde_json::from_str::<Response>(line.trim()).unwrap(),
            Response::Hello { .. }
        ));
        line.clear();
        buf_reader.read_line(&mut line).await.unwrap();
        assert!(matches!(
            serde_json::from_str::<Response>(line.trim()).unwrap(),
            Response::Assignment(None)
        ));
        line.clear();
        buf_reader.read_line(&mut line).await.unwrap();
        assert!(matches!(
            serde_json::from_str::<Response>(line.trim()).unwrap(),
            Response::Error(err) if err.code == ErrorCode::PermissionDenied && err.message.contains("Unix socket")
        ));
        drop(buf_reader);
        drop(reader);
        drop(writer);
        server_task.await.unwrap().unwrap();

        // Oversized line without newline is rejected instead of growing unboundedly.
        let (mut client_stream, server_stream) = tokio::io::duplex(64 * 1024);
        let server_task = tokio::spawn(handle_stream(server, server_stream, PeerKind::Tcp, None));
        let oversized = vec![b'a'; MAX_REQUEST_BYTES + 16];
        let _ = client_stream.write_all(&oversized).await;
        drop(client_stream);
        let result = server_task.await.unwrap();
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("exceeds maximum size")
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn multi_user_rbac_redaction_and_node_capability_matching() {
        let (server, root) = test_server("multi-user-rbac");
        let admin = Caller::User {
            username: "admin1".into(),
            uid: 1000,
            role: UserRole::Admin,
        };
        let alice = Caller::User {
            username: "alice".into(),
            uid: 1001,
            role: UserRole::User,
        };
        let bob = Caller::User {
            username: "bob".into(),
            uid: 1002,
            role: UserRole::User,
        };
        let root_caller = Caller::User {
            username: "root".into(),
            uid: 0,
            role: UserRole::Admin,
        };

        server
            .handle_as(
                &admin,
                Request::UserAdd {
                    username: "admin1".into(),
                    role: UserRole::Admin,
                    email: Some("admin@lab.edu".into()),
                    default_mail_events: vec![],
                },
            )
            .unwrap();
        server
            .handle_as(
                &admin,
                Request::UserAdd {
                    username: "alice".into(),
                    role: UserRole::User,
                    email: Some("alice@lab.edu".into()),
                    default_mail_events: vec!["end".into(), "fail".into()],
                },
            )
            .unwrap();
        server
            .handle_as(
                &admin,
                Request::UserAdd {
                    username: "bob".into(),
                    role: UserRole::User,
                    email: None,
                    default_mail_events: vec![],
                },
            )
            .unwrap();

        // Last enabled admin cannot be demoted or disabled.
        assert!(
            server
                .handle_as(
                    &admin,
                    Request::UserSetRole {
                        username: "admin1".into(),
                        role: UserRole::User,
                    },
                )
                .is_err()
        );
        assert!(
            server
                .handle_as(
                    &admin,
                    Request::UserSetEnabled {
                        username: "admin1".into(),
                        enabled: false,
                    },
                )
                .is_err()
        );

        // Root cannot submit compute tasks.
        assert!(
            server
                .handle_as(
                    &root_caller,
                    Request::Submit {
                        request_id: None,
                        spec: spec("root-job", 1),
                    },
                )
                .is_err()
        );

        // Regular users cannot run admin or node RPCs.
        assert!(server.handle_as(&alice, Request::UserList).is_err());
        assert!(
            server
                .handle_as(
                    &alice,
                    Request::Clean {
                        older_than_seconds: None,
                    },
                )
                .is_err()
        );
        assert!(
            server
                .handle_as(
                    &alice,
                    Request::Poll {
                        node: "fed1".into(),
                    },
                )
                .is_err()
        );

        // Bob has no email, so explicit mail_events must be rejected on submit.
        let mut bob_mail_spec = spec("bob-mail", 1);
        bob_mail_spec.mail_events = Some(vec!["end".into()]);
        assert!(
            server
                .handle_as(
                    &bob,
                    Request::Submit {
                        request_id: None,
                        spec: bob_mail_spec,
                    },
                )
                .is_err()
        );

        // Alice submits with secret env; inherits default mail_events.
        let mut alice_spec = spec("alice-job", 1);
        alice_spec.env = vec![("API_KEY".into(), "top-secret".into())];
        let Response::Submitted {
            task: alice_task, ..
        } = server
            .handle_as(
                &alice,
                Request::Submit {
                    request_id: None,
                    spec: alice_spec,
                },
            )
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(alice_task.owner.as_deref(), Some("alice"));
        assert_eq!(
            alice_task.spec.mail_events.as_deref(),
            Some(&["end".to_owned(), "fail".to_owned()][..])
        );

        // Bob submits his own job.
        let Response::Submitted { task: bob_task, .. } = server
            .handle_as(
                &bob,
                Request::Submit {
                    request_id: None,
                    spec: spec("bob-job", 1),
                },
            )
            .unwrap()
        else {
            panic!()
        };

        // Bob can view all tasks, but Alice's env is redacted.
        let Response::Tasks(all_tasks) = server
            .handle_as(
                &bob,
                Request::List {
                    state: None,
                    owner: None,
                    mine: false,
                    active_only: false,
                    limit: None,
                },
            )
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(all_tasks.len(), 2);
        let alice_seen_by_bob = all_tasks.iter().find(|t| t.id == alice_task.id).unwrap();
        assert!(alice_seen_by_bob.spec.env.is_empty());

        // Filtering by mine and owner works in a single request.
        let Response::Tasks(mine) = server
            .handle_as(
                &bob,
                Request::List {
                    state: None,
                    owner: None,
                    mine: true,
                    active_only: false,
                    limit: None,
                },
            )
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(mine.len(), 1);
        assert_eq!(mine[0].id, bob_task.id);
        assert!(
            server
                .handle_as(
                    &bob,
                    Request::List {
                        state: None,
                        owner: Some("alice".into()),
                        mine: true,
                        active_only: false,
                        limit: None,
                    },
                )
                .is_err()
        );
        assert!(
            server
                .handle_as(
                    &bob,
                    Request::UserUpdateSelf {
                        email: Some("bob@lab.edu".into()),
                        clear_email: true,
                        default_mail_events: None,
                    },
                )
                .is_err()
        );
        // smtp_notifications capability is only advertised when notifications are enabled.
        assert!(
            !server
                .server_capabilities(false)
                .iter()
                .any(|cap| cap == "smtp_notifications")
        );

        // Alice and Admin still see Alice's full env.
        let Response::Task(alice_self) = server
            .handle_as(&alice, Request::Get { id: alice_task.id })
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(alice_self.spec.env.len(), 1);
        let Response::Task(alice_admin) = server
            .handle_as(&admin, Request::Get { id: alice_task.id })
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(alice_admin.spec.env.len(), 1);

        // Bob cannot cancel Alice's task, but Admin can.
        assert!(
            server
                .handle_as(&bob, Request::Cancel { id: alice_task.id })
                .is_err()
        );
        server
            .handle_as(&admin, Request::Cancel { id: alice_task.id })
            .unwrap();

        // Node capability matching: restrict fed1 to alice only -> bob's task is not assigned.
        server
            .nodes
            .lock()
            .unwrap()
            .get_mut("fed1")
            .unwrap()
            .capabilities = vec!["task_user:alice".into()];
        let Response::Assignment(assigned) = server
            .handle_as(
                &Caller::Node,
                Request::Poll {
                    node: "fed1".into(),
                },
            )
            .unwrap()
        else {
            panic!()
        };
        assert!(assigned.is_none());

        // Allowing bob on fed1 permits polling bob's task.
        server
            .nodes
            .lock()
            .unwrap()
            .get_mut("fed1")
            .unwrap()
            .capabilities = vec!["multi_user".into(), "allow_user:bob".into()];
        let Response::Assignment(Some(assigned)) = server
            .handle_as(
                &Caller::Node,
                Request::Poll {
                    node: "fed1".into(),
                },
            )
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(assigned.task.id, bob_task.id);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn notifications_outbox_enqueues_deduplicates_retries_and_alerts_admins() {
        let (server, root) = test_server("mail-outbox");
        let server =
            server.with_notifications_enabled(vec!["ops@lab.edu".into()], vec!["lab.edu".into()]);
        assert!(
            server
                .server_capabilities(false)
                .iter()
                .any(|cap| cap == "smtp_notifications")
        );
        let admin = Caller::User {
            username: "admin1".into(),
            uid: 1000,
            role: UserRole::Admin,
        };
        let alice = Caller::User {
            username: "alice".into(),
            uid: 1001,
            role: UserRole::User,
        };
        server
            .handle_as(
                &admin,
                Request::UserAdd {
                    username: "admin1".into(),
                    role: UserRole::Admin,
                    email: Some("admin@lab.edu".into()),
                    default_mail_events: vec![],
                },
            )
            .unwrap();
        server
            .handle_as(
                &admin,
                Request::UserAdd {
                    username: "alice".into(),
                    role: UserRole::User,
                    email: Some("alice@lab.edu".into()),
                    default_mail_events: vec!["begin".into(), "end".into(), "fail".into()],
                },
            )
            .unwrap();
        // Domain restriction enforced on self-update.
        assert!(
            server
                .handle_as(
                    &alice,
                    Request::UserUpdateSelf {
                        email: Some("alice@external.org".into()),
                        clear_email: false,
                        default_mail_events: None,
                    },
                )
                .is_err()
        );

        let Response::Submitted { task, .. } = server
            .handle_as(
                &alice,
                Request::Submit {
                    request_id: None,
                    spec: spec("notify-job", 1),
                },
            )
            .unwrap()
        else {
            panic!()
        };
        let claimed = poll_assignment(&server).unwrap().task;
        // Begin notification enqueued for alice.
        let notifs = server.store.list_notifications().unwrap();
        assert_eq!(notifs.len(), 1);
        assert_eq!(notifs[0].event_kind, "begin");
        assert_eq!(notifs[0].recipient, "alice@lab.edu");

        // Lease expiry enqueues quarantine alerts for admin@lab.edu and ops@lab.edu.
        let expired = server
            .store
            .reap_expired(crate::now_seconds() + 100)
            .unwrap();
        server.notify_quarantine(&expired).unwrap();
        // Re-running notify_quarantine deduplicates cleanly.
        server.notify_quarantine(&expired).unwrap();
        let notifs = server.store.list_notifications().unwrap();
        assert_eq!(notifs.len(), 3);
        assert_eq!(
            notifs
                .iter()
                .filter(|n| n.event_kind == "quarantine")
                .count(),
            2
        );

        // Complete task -> enqueues 'end' notification; duplicate complete does not re-enqueue.
        let result = TaskResult {
            id: task.id,
            node: Some("fed1".into()),
            state: TaskState::Done,
            exit_code: Some(0),
            error: None,
            attempt: claimed.attempt,
            lease_id: claimed.lease_id.clone(),
        };
        server.complete(&result).unwrap();
        server.complete(&result).unwrap();
        let notifs = server.store.list_notifications().unwrap();
        assert_eq!(notifs.len(), 4);
        assert_eq!(notifs[3].event_kind, "end");

        // Exercise outbox processor: first delivery fails -> scheduled for retry, then succeeds.
        let mut limiter = crate::mailer::RateLimiter::default();
        let now = crate::now_seconds() + 1;
        let mut first_fail = true;
        let processed =
            crate::mailer::process_due_batch(&server.store, now, 20, &mut limiter, |_notif| {
                let fail = first_fail;
                first_fail = false;
                async move {
                    if fail {
                        anyhow::bail!("transient smtp timeout");
                    }
                    Ok(())
                }
            })
            .await
            .unwrap();
        assert_eq!(processed, 4);
        let after = server.store.list_notifications().unwrap();
        assert_eq!(after[0].status, "pending");
        assert_eq!(after[0].attempts, 1);
        assert_eq!(after[1].status, "sent");
        assert_eq!(after[2].status, "sent");
        assert_eq!(after[3].status, "sent");

        // Retry after backoff succeeds.
        let processed = crate::mailer::process_due_batch(
            &server.store,
            after[0].next_retry_at,
            20,
            &mut limiter,
            |_| async { Ok(()) },
        )
        .await
        .unwrap();
        assert_eq!(processed, 1);
        assert_eq!(server.store.list_notifications().unwrap()[0].status, "sent");
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn bootstrap_admin_adding_another_user_does_not_lock_themselves_out() {
        let (server, root) = test_server("bootstrap-admin");
        let caller = Caller::User {
            username: "founder".into(),
            uid: 1000,
            role: UserRole::Admin,
        };
        server
            .handle_as(
                &caller,
                Request::UserAdd {
                    username: "alice".into(),
                    role: UserRole::User,
                    email: None,
                    default_mail_events: vec![],
                },
            )
            .unwrap();
        let founder = server.store.get_user("founder").unwrap().unwrap();
        assert_eq!(founder.role, UserRole::Admin);
        assert!(founder.enabled);
        let alice = server.store.get_user("alice").unwrap().unwrap();
        assert_eq!(alice.role, UserRole::User);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn lease_id_is_random_and_completion_verifies_node_ownership() {
        let (server, root) = test_server("lease-node-auth");
        let t1 = submit_resources(&server, "job1", 1, 1024, 0);
        let t2 = submit_resources(&server, "job2", 1, 1024, 0);
        let a1 = poll_assignment(&server).unwrap();
        let a2 = poll_assignment(&server).unwrap();
        let l1 = a1.task.lease_id.clone().unwrap();
        let l2 = a2.task.lease_id.clone().unwrap();
        assert_ne!(l1, format!("tri-{}-attempt-1", t1.id));
        assert!(l1.len() >= 36);
        assert_ne!(
            l1.rsplit('-').next(),
            l2.rsplit('-').next(),
            "lease tokens must be randomly generated"
        );

        // Missing node field is rejected for Caller::Node.
        let err = server
            .handle_as(
                &Caller::Node,
                Request::Complete {
                    result: TaskResult {
                        id: t1.id,
                        node: None,
                        state: TaskState::Done,
                        exit_code: Some(0),
                        error: None,
                        attempt: 1,
                        lease_id: Some(l1.clone()),
                    },
                },
            )
            .unwrap_err();
        assert!(err.to_string().contains("node name"));

        // Spoofed node cannot complete another node's task even with the right lease_id.
        server
            .handle_as(
                &Caller::Node,
                Request::Complete {
                    result: TaskResult {
                        id: t1.id,
                        node: Some("evil-node".into()),
                        state: TaskState::Done,
                        exit_code: Some(0),
                        error: None,
                        attempt: 1,
                        lease_id: Some(l1.clone()),
                    },
                },
            )
            .unwrap();
        assert_eq!(
            server.store.get(t1.id).unwrap().unwrap().state,
            TaskState::Run
        );

        // Matching node succeeds.
        server
            .handle_as(
                &Caller::Node,
                Request::Complete {
                    result: TaskResult {
                        id: t1.id,
                        node: Some("fed1".into()),
                        state: TaskState::Done,
                        exit_code: Some(0),
                        error: None,
                        attempt: 1,
                        lease_id: Some(l1),
                    },
                },
            )
            .unwrap();
        assert_eq!(
            server.store.get(t1.id).unwrap().unwrap().state,
            TaskState::Done
        );
        assert_eq!(
            server.store.get(t2.id).unwrap().unwrap().state,
            TaskState::Run
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn non_loopback_tcp_bind_requires_node_token_by_default() {
        let loopback: std::net::SocketAddr = "127.0.0.1:7400".parse().unwrap();
        let wildcard: std::net::SocketAddr = "0.0.0.0:7400".parse().unwrap();
        assert!(validate_tcp_bind_security(loopback, false, false).is_ok());
        assert!(validate_tcp_bind_security(wildcard, false, false).is_err());
        assert!(validate_tcp_bind_security(wildcard, true, false).is_ok());
        assert!(validate_tcp_bind_security(wildcard, false, true).is_ok());
    }

    #[test]
    fn structured_errors_active_filter_and_resolved_group_scheduling() {
        let (server, root) = test_server("p1-protocol-and-filter");
        // Missing task returns structured NotFound (retryable = false).
        let Response::Error(err) = server.handle(Request::Get { id: 999 }).unwrap() else {
            panic!("expected structured error");
        };
        assert_eq!(err.code, ErrorCode::NotFound);
        assert!(!err.retryable);

        // Active-only filter and limit push down cleanly.
        let t1 = submit_resources(&server, "t1", 1, 1024, 0);
        let t2 = submit_resources(&server, "t2", 1, 1024, 0);
        let t3 = submit_resources(&server, "t3", 1, 1024, 0);
        let a1 = poll_assignment(&server).unwrap();
        server
            .handle(Request::Complete {
                result: TaskResult {
                    id: t1.id,
                    node: Some("fed1".into()),
                    state: TaskState::Done,
                    exit_code: Some(0),
                    error: None,
                    attempt: 1,
                    lease_id: a1.task.lease_id,
                },
            })
            .unwrap();
        let Response::Tasks(active) = server
            .handle(Request::List {
                state: None,
                owner: None,
                mine: false,
                active_only: true,
                limit: None,
            })
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(
            active.iter().map(|t| t.id).collect::<Vec<_>>(),
            vec![t2.id, t3.id]
        );
        let Response::Tasks(limited) = server
            .handle(Request::List {
                state: None,
                owner: None,
                mine: false,
                active_only: false,
                limit: Some(2),
            })
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(
            limited.iter().map(|t| t.id).collect::<Vec<_>>(),
            vec![t2.id, t3.id]
        );

        // Resolved allow_group rejects non-member users at scheduling time instead of mis-assigning.
        let mut node = node_view(&server);
        node.capabilities = vec![
            "multi_user".into(),
            "allow_group:lab".into(),
            "allow_group_resolved:lab".into(),
            "allow_user:alice".into(),
        ];
        assert!(node_supports_owner(&node, Some("alice")));
        assert!(!node_supports_owner(&node, Some("bob")));
        // Unresolved allow_group still falls back to node-side check.
        node.capabilities = vec!["multi_user".into(), "allow_group:ldap-lab".into()];
        assert!(node_supports_owner(&node, Some("bob")));
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[derive(Debug, Clone, Copy)]
enum PeerKind {
    Unix(u32),
    Tcp,
}

const MAX_CONCURRENT_UNIX_CONNECTIONS: usize = 128;
const MAX_CONCURRENT_TCP_CONNECTIONS: usize = 128;

fn validate_tcp_bind_security(
    addr: std::net::SocketAddr,
    has_token: bool,
    allow_unauthenticated: bool,
) -> Result<()> {
    if !has_token && !addr.ip().is_loopback() && !allow_unauthenticated {
        anyhow::bail!(
            "refusing to bind unauthenticated TCP listener on non-loopback address {addr}; set TRI_NODE_TOKEN (or set TRI_ALLOW_UNAUTHENTICATED_TCP=1 to override)"
        );
    }
    Ok(())
}

fn parse_socket_mode() -> Result<u32> {
    let raw = match std::env::var("TRI_SOCKET_MODE") {
        Ok(val) if !val.trim().is_empty() => val,
        _ => return Ok(0o600),
    };
    let trimmed = raw.trim().trim_start_matches("0o");
    let mode = u32::from_str_radix(trimmed, 8)
        .with_context(|| format!("invalid octal TRI_SOCKET_MODE {raw:?}"))?;
    anyhow::ensure!(mode <= 0o777, "TRI_SOCKET_MODE must be <= 0777");
    Ok(mode)
}

async fn handle_stream<S>(
    server: Server,
    stream: S,
    peer: PeerKind,
    expected_token: Option<String>,
) -> Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let (reader, mut writer) = tokio::io::split(stream);
    let mut reader = BufReader::new(reader);
    let Some(first_request) = read_request(&mut reader).await? else {
        return Ok(());
    };
    let Request::Hello {
        protocol_version,
        auth_token,
    } = first_request
    else {
        write_response(
            &mut writer,
            &Response::Error(ApiError::invalid_request(
                "protocol hello required as the first request",
            )),
        )
        .await?;
        return Ok(());
    };
    if protocol_version != PROTOCOL_VERSION {
        write_response(
            &mut writer,
            &Response::Error(ApiError::invalid_request(format!(
                "protocol version mismatch: client={protocol_version}, server={PROTOCOL_VERSION}"
            ))),
        )
        .await?;
        return Ok(());
    }
    let caller = match peer {
        PeerKind::Tcp => {
            if let Some(expected) = expected_token.as_deref()
                && !constant_time_eq(
                    expected.as_bytes(),
                    auth_token.as_deref().unwrap_or("").as_bytes(),
                )
            {
                write_response(
                    &mut writer,
                    &Response::Error(ApiError::permission_denied("authentication failed")),
                )
                .await?;
                return Ok(());
            }
            Caller::Node
        }
        PeerKind::Unix(uid) => match server.authenticate_unix_uid(uid) {
            Ok(caller) => caller,
            Err(error) => {
                write_response(&mut writer, &Response::Error(classify_error(&error))).await?;
                return Ok(());
            }
        },
    };
    let server_capabilities = server.server_capabilities(expected_token.is_some());
    write_response(
        &mut writer,
        &Response::Hello {
            protocol_version: PROTOCOL_VERSION,
            capabilities: server_capabilities,
        },
    )
    .await?;
    while let Some(request) = read_request(&mut reader).await? {
        let response = match request {
            Request::UserTestMail { recipient } => {
                match server.handle_test_mail(&caller, recipient).await {
                    Ok(response) => response,
                    Err(error) => Response::Error(classify_error(&error)),
                }
            }
            other => match server.handle_as(&caller, other) {
                Ok(response) => response,
                Err(error) => Response::Error(classify_error(&error)),
            },
        };
        write_response(&mut writer, &response).await?;
    }
    Ok(())
}

fn classify_error(error: &anyhow::Error) -> ApiError {
    if let Some(api) = error.downcast_ref::<ApiError>() {
        return api.clone();
    }
    let message = error.to_string();
    if message.starts_with("request_id_reused:") {
        ApiError::new(ErrorCode::RequestIdReused, message, false)
    } else if message.starts_with("external_id_conflict:") {
        ApiError::new(ErrorCode::ExternalIdConflict, message, false)
    } else if message.starts_with("permission denied:")
        || message.contains("is not registered")
        || message.contains("is disabled")
        || message.contains("root cannot submit")
        || message.contains("root does not have")
        || message.contains("authentication failed")
    {
        ApiError::permission_denied(message)
    } else if message.contains("does not exist") {
        ApiError::not_found(message)
    } else if message.contains("already exists")
        || message.contains("cannot demote")
        || message.contains("cannot disable")
        || message.contains("is not an unresolved execution")
        || message.contains("retry requires")
    {
        ApiError::conflict(message)
    } else if message.contains("must be greater than zero")
        || message.contains("must not be empty")
        || message.contains("must be an absolute path")
        || message.contains("must include node name")
        || message.contains("cannot specify both")
        || message.contains("SMTP is not configured")
        || message.contains("no email configured")
        || message.contains("no recipient specified")
        || message.contains("invalid email")
        || message.contains("invalid mail event")
        || message.contains("invalid role")
        || message.contains("username")
        || message.contains("not in TRI_MAIL_ALLOWED_DOMAINS")
        || message.contains("protocol version mismatch")
    {
        ApiError::invalid_request(message)
    } else {
        ApiError::internal(message)
    }
}

const MAX_REQUEST_BYTES: usize = 1024 * 1024;
const STREAM_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    let mut diff = left.len() ^ right.len();
    for (&a, &b) in left.iter().zip(right.iter()) {
        diff |= (a ^ b) as usize;
    }
    diff == 0
}

async fn read_request<R>(reader: &mut BufReader<R>) -> Result<Option<Request>>
where
    R: tokio::io::AsyncRead + Unpin,
{
    loop {
        let mut buf = Vec::new();
        let mut found_newline = false;
        while !found_newline {
            let available = tokio::time::timeout(STREAM_READ_TIMEOUT, reader.fill_buf())
                .await
                .context("request read timed out")??;
            if available.is_empty() {
                break;
            }
            let (take, hit_newline) = match available.iter().position(|&b| b == b'\n') {
                Some(pos) => (pos + 1, true),
                None => (available.len(), false),
            };
            anyhow::ensure!(
                buf.len() + take <= MAX_REQUEST_BYTES,
                "request exceeds maximum size of {MAX_REQUEST_BYTES} bytes"
            );
            buf.extend_from_slice(&available[..take]);
            reader.consume(take);
            found_newline = hit_newline;
        }
        if buf.is_empty() {
            return Ok(None);
        }
        let line = std::str::from_utf8(&buf).context("request is not valid UTF-8")?;
        if line.trim().is_empty() {
            continue;
        }
        return Ok(Some(
            serde_json::from_str(line.trim()).context("invalid request")?,
        ));
    }
}

async fn write_response<W>(writer: &mut W, response: &Response) -> Result<()>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    writer
        .write_all((serde_json::to_string(response)? + "\n").as_bytes())
        .await?;
    writer.flush().await?;
    Ok(())
}
