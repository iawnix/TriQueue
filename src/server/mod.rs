mod rpc;
use rpc::*;
pub use scheduler::SchedulerPolicy;
use scheduler::*;
mod scheduler;
#[cfg(test)]
mod tests;

use crate::mailer::{
    Mailer, SmtpConfig, allowed_domains_from_env, format_quarantine_email, format_task_email,
    validate_email,
};
use crate::model::{
    NodeHeartbeat, NodeInfo, NodeRegistration, Task, TaskId, TaskState, UserInfo, UserRole,
};
use crate::protocol::{ApiError, PROTOCOL_VERSION, Request, Response, capabilities};
use crate::store::{DependencyStatus, LEASE_SECONDS, Store};
use crate::{socket_path, tcp_addr};
use anyhow::{Context, Result};
use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use tokio::net::{TcpListener, UnixListener};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Caller {
    User {
        username: String,
        uid: u32,
        role: UserRole,
    },
    /// Compute client over TCP. `Some(name)` when authenticated with a per-node token:
    /// the connection may then only act as that node.
    Node(Option<String>),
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
            Self::Node(_) | Self::Internal => None,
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
    pub scheduler_policy: SchedulerPolicy,
    schedule_lock: Arc<Mutex<()>>,
}

impl Server {
    pub fn new(store: Store) -> Self {
        // Known nodes start offline until they register or heartbeat again.
        let nodes: HashMap<String, NodeInfo> = match store.load_nodes() {
            Ok(nodes) => nodes
                .into_iter()
                .map(|mut node| {
                    node.online = false;
                    (node.name.clone(), node)
                })
                .collect(),
            Err(error) => {
                tracing::warn!(error = %format_args!("{error:#}"), "failed to load persisted node registrations");
                HashMap::new()
            }
        };
        Self {
            store: Arc::new(store),
            nodes: Arc::new(Mutex::new(nodes)),
            mailer: None,
            allowed_mail_domains: Arc::new(allowed_domains_from_env()),
            admin_emails: Arc::new(Vec::new()),
            notifications_enabled: false,
            scheduler_policy: SchedulerPolicy::default(),
            schedule_lock: Arc::new(Mutex::new(())),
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
        self.scheduler_policy = SchedulerPolicy::from_env()?;
        tracing::info!(policy = ?self.scheduler_policy, "scheduler policy");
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
        let node_auth = Arc::new(NodeAuth::from_env()?);
        let allow_unauth_tcp = std::env::var("TRI_ALLOW_UNAUTHENTICATED_TCP")
            .ok()
            .is_some_and(|v| matches!(v.trim(), "1" | "true" | "yes"));
        validate_tcp_bind_security(tcp.local_addr()?, node_auth.is_enabled(), allow_unauth_tcp)?;
        if !node_auth.is_enabled() {
            tracing::warn!(
                addr = %tcp.local_addr()?,
                "TCP node authentication is disabled; set TRI_NODE_TOKEN or TRI_NODE_TOKENS_FILE for compute-client authentication"
            );
        }
        if !node_auth.per_node.is_empty() {
            tracing::info!(
                nodes = node_auth.per_node.len(),
                shared_token = node_auth.shared.is_some(),
                "per-node tokens loaded; bound nodes may only act under their own name"
            );
        }
        let tls = crate::tls::server_acceptor_from_env()?;
        match &tls {
            Some((_, fingerprint)) => tracing::info!(
                %fingerprint,
                "TLS enabled on the node port; set TRI_TLS_SERVER_FINGERPRINT={fingerprint} on compute clients"
            ),
            None if !tcp.local_addr()?.ip().is_loopback() => tracing::warn!(
                addr = %tcp.local_addr()?,
                "node TCP traffic is NOT encrypted: tokens and task specifications (including environment variables) travel in plaintext and compute clients cannot verify the server; set TRI_TLS_CERT/TRI_TLS_KEY or run over an encrypted network such as WireGuard"
            ),
            None => {}
        }
        let tls_acceptor = tls.map(|(acceptor, _)| acceptor);
        tracing::info!(socket = %socket.display(), tcp = %tcp.local_addr()?, "tri-server ready");

        let reaper = self.clone();
        let mut reaper_shutdown = shutdown_rx.clone();
        let reaper_handle = tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(2));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        let reaper = reaper.clone();
                        match tokio::task::spawn_blocking(move || reaper.reap_expired()).await {
                            Ok(Ok(())) => {}
                            Ok(Err(error)) => {
                                tracing::warn!(error = %format_args!("{error:#}"), "failed to reap expired task leases");
                            }
                            Err(error) => {
                                tracing::warn!(error = %format_args!("{error:#}"), "reaper task panicked");
                            }
                        }
                    }
                    _ = reaper_shutdown.changed() => break,
                }
            }
        });

        let unix_limit = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_UNIX_CONNECTIONS));
        let tcp_limit = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_TCP_CONNECTIONS));
        let uid_limit = PeerLimiter::<u32>::new(MAX_CONNECTIONS_PER_UID);
        let ip_limit = PeerLimiter::<std::net::IpAddr>::new(MAX_CONNECTIONS_PER_TCP_PEER);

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
                                    tracing::warn!(error = %format_args!("{error:#}"), "failed to read Unix peer credentials");
                                    continue;
                                }
                            };
                            let Some(peer_guard) = uid_limit.try_acquire(peer_uid) else {
                                tracing::warn!(uid = peer_uid, "per-user Unix connection limit reached; dropping connection");
                                continue;
                            };
                            let no_auth = Arc::new(NodeAuth::default());
                            tokio::spawn(async move {
                                let _permit = permit;
                                let _peer_guard = peer_guard;
                                if let Err(error) =
                                    handle_stream(server, stream, PeerKind::Unix(peer_uid), no_auth).await
                                {
                                    tracing::warn!(uid = peer_uid, error = %format_args!("{error:#}"), "Unix request failed");
                                }
                            });
                        }
                        Err(error) => {
                            tracing::error!(error = %format_args!("{error:#}"), "Unix accept failed");
                            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                        }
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
                        let Some(peer_guard) = ip_limit.try_acquire(peer.ip()) else {
                            tracing::warn!(%peer, "per-host TCP connection limit reached; dropping connection");
                            continue;
                        };
                        let server = self.clone();
                        let node_auth = node_auth.clone();
                        let tls_acceptor = tls_acceptor.clone();
                        tokio::spawn(async move {
                            let _permit = permit;
                            let _peer_guard = peer_guard;
                            let handshake_deadline =
                                tokio::time::Instant::now() + HANDSHAKE_TIMEOUT;
                            let result = match tls_acceptor {
                                Some(acceptor) => {
                                    match tokio::time::timeout_at(
                                        handshake_deadline,
                                        acceptor.accept(stream),
                                    )
                                    .await
                                    {
                                        Ok(Ok(stream)) => {
                                            handle_stream_with_deadline(
                                                server,
                                                stream,
                                                PeerKind::Tcp,
                                                node_auth,
                                                handshake_deadline,
                                            )
                                            .await
                                        }
                                        Ok(Err(error)) => {
                                            Err(anyhow::Error::new(error).context("TLS handshake failed"))
                                        }
                                        Err(_) => Err(anyhow::anyhow!("TLS handshake timed out")),
                                    }
                                }
                                None => {
                                    handle_stream_with_deadline(
                                        server,
                                        stream,
                                        PeerKind::Tcp,
                                        node_auth,
                                        handshake_deadline,
                                    )
                                    .await
                                }
                            };
                            if let Err(error) = result {
                                tracing::warn!(%peer, error = %format_args!("{error:#}"), "TCP request failed");
                            }
                        });
                    }
                    Err(error) => {
                        tracing::error!(error = %format_args!("{error:#}"), "TCP accept failed");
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
            crate::api_ensure!(
                user.enabled,
                permission_denied,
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
        crate::api_bail!(
            permission_denied,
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
                crate::api_ensure!(
                    matches!(caller, Caller::Node(_) | Caller::Internal),
                    permission_denied,
                    "permission denied: node RPC is only allowed for compute clients"
                );
            } else {
                crate::api_ensure!(
                    !matches!(caller, Caller::Node(_)),
                    permission_denied,
                    "permission denied: CLI requests require the server Unix socket"
                );
            }
        }

        if is_node_rpc && let Caller::Node(Some(bound)) = caller {
            let claimed = match &request {
                Request::Register { node } => Some(node.name.as_str()),
                Request::Reconcile { node, .. } | Request::Poll { node } => Some(node.as_str()),
                Request::Heartbeat { heartbeat } => Some(heartbeat.name.as_str()),
                Request::Complete { result } => result.node.as_deref(),
                _ => None,
            };
            crate::api_ensure!(
                claimed == Some(bound.as_str()),
                permission_denied,
                "permission denied: node token is bound to {bound:?}, but the request acts as {claimed:?}"
            );
        }

        match request {
            Request::Hello {
                protocol_version, ..
            } => {
                crate::api_ensure!(
                    protocol_version == PROTOCOL_VERSION,
                    invalid_request,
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
                    crate::api_bail!(
                        permission_denied,
                        "root cannot submit compute tasks; run as a non-root user"
                    );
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
                                crate::api_ensure!(
                                    has_email,
                                    invalid_request,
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
                crate::api_ensure!(
                    !(mine && owner.is_some()),
                    invalid_request,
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
                let owner = self
                    .store
                    .get(id)?
                    .and_then(|task| task.owner)
                    .or_else(|| history.attempts.first().and_then(|t| t.owner.clone()));
                let can_view = caller.is_admin()
                    || (caller.username().is_some() && owner.as_deref() == caller.username());
                history.attempts = history
                    .attempts
                    .into_iter()
                    .map(|task| task.redacted_for_viewer(caller.username(), caller.is_admin()))
                    .collect();
                if !can_view {
                    for event in &mut history.events {
                        if event.detail.is_some() {
                            event.detail = Some("<hidden>".to_owned());
                        }
                    }
                }
                Ok(Response::History(history))
            }
            Request::ConfirmStopped {
                id,
                attempt,
                reason,
                retry,
            } => {
                crate::api_ensure!(
                    caller.is_admin(),
                    permission_denied,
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
                        tracing::warn!(task = task.id, error = %format_args!("{error:#}"), "failed to enqueue notification");
                    }
                }
                Ok(Response::Task(task))
            }
            Request::GetExternal { external_id } => match self.store.get_external(&external_id)? {
                Some(task)
                    if caller.is_admin()
                        || (caller.username().is_some()
                            && task.owner.as_deref() == caller.username()) =>
                {
                    Ok(Response::Task(
                        task.redacted_for_viewer(caller.username(), caller.is_admin()),
                    ))
                }
                _ => Ok(Response::Error(ApiError::not_found(format!(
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
                    crate::api_ensure!(
                        existing.owner.as_deref() == caller.username(),
                        permission_denied,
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
                            tracing::warn!(task = task.id, error = %format_args!("{error:#}"), "failed to enqueue cancel notification");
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
                crate::api_ensure!(
                    caller.is_admin(),
                    permission_denied,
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
                Caller::Node(_) => unreachable!(),
            },
            Request::UserUpdateSelf {
                email,
                clear_email,
                default_mail_events,
            } => {
                let Caller::User { username, uid, .. } = caller else {
                    anyhow::bail!("no user identity to update");
                };
                crate::api_ensure!(
                    *uid != 0,
                    permission_denied,
                    "root does not have a task user profile; use --user <USERNAME> as administrator"
                );
                crate::api_ensure!(
                    !(clear_email && email.is_some()),
                    invalid_request,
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
                crate::api_ensure!(
                    caller.is_admin(),
                    permission_denied,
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
                crate::api_ensure!(
                    caller.is_admin(),
                    permission_denied,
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
                crate::api_ensure!(
                    caller.is_admin(),
                    permission_denied,
                    "permission denied: administrator role required"
                );
                Ok(Response::User(self.store.set_user_role(&username, role)?))
            }
            Request::UserSetEmail { username, email } => {
                crate::api_ensure!(
                    caller.is_admin(),
                    permission_denied,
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
                crate::api_ensure!(
                    caller.is_admin(),
                    permission_denied,
                    "permission denied: administrator role required"
                );
                Ok(Response::User(
                    self.store
                        .set_user_mail_events(&username, &default_mail_events)?,
                ))
            }
            Request::UserSetEnabled { username, enabled } => {
                crate::api_ensure!(
                    caller.is_admin(),
                    permission_denied,
                    "permission denied: administrator role required"
                );
                Ok(Response::User(
                    self.store.set_user_enabled(&username, enabled)?,
                ))
            }
            Request::UserTestMail { .. } => {
                crate::api_ensure!(
                    caller.is_admin(),
                    permission_denied,
                    "permission denied: administrator role required"
                );
                anyhow::bail!(
                    "test mail requires an active async server stream with SMTP configured"
                )
            }
            Request::Register { node } => {
                self.register(node)?;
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
                if matches!(caller, Caller::Node(_)) {
                    crate::api_ensure!(
                        result
                            .node
                            .as_deref()
                            .is_some_and(|node| !node.trim().is_empty()),
                        invalid_request,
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
        crate::api_ensure!(
            !matches!(caller, Caller::Node(_)),
            permission_denied,
            "permission denied: CLI requests require the server Unix socket"
        );
        crate::api_ensure!(
            caller.is_admin(),
            permission_denied,
            "permission denied: administrator role required"
        );
        let Some(mailer) = &self.mailer else {
            crate::api_bail!(
                invalid_request,
                "SMTP is not configured; set TRI_SMTP_HOST and TRI_SMTP_FROM on tri-server"
            );
        };
        let target = if let Some(raw) = recipient {
            validate_email(&raw, &self.allowed_mail_domains)?
        } else if let Some(username) = caller.username().map(str::to_owned)
            && let Some(user) = {
                let store = self.store.clone();
                tokio::task::spawn_blocking(move || store.get_user(&username))
                    .await
                    .map_err(|error| anyhow::anyhow!("user lookup panicked: {error}"))??
            }
            && let Some(email) = user.email
        {
            email
        } else if let Some(first_admin) = self.admin_emails.first() {
            first_admin.clone()
        } else {
            crate::api_bail!(
                invalid_request,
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

    fn register(&self, node: NodeRegistration) -> Result<()> {
        let name = node.name.clone();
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
        let snapshot = nodes.get(&name).cloned();
        drop(nodes);
        if let Some(node) = snapshot {
            self.store.save_node(&node)?;
        }
        Ok(())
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
            tracing::warn!(error = %format_args!("{error:#}"), "failed to enqueue quarantine notifications");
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
        // Serialize scheduling decisions (two concurrent claims must not pick the same
        // free CPUs) without holding the node map lock during database work.
        let _schedule = self.schedule_lock.lock().unwrap_or_else(|e| e.into_inner());
        let (node, online_nodes) = {
            let nodes = self.nodes.lock().expect("nodes mutex poisoned");
            let current = match nodes.get(node_name) {
                Some(node) if node.online => node.clone(),
                _ => return Ok(None),
            };
            let online: Vec<NodeInfo> = nodes.values().filter(|n| n.online).cloned().collect();
            (current, online)
        };
        let expired = self.store.reap_expired(crate::now_seconds())?;
        if let Err(error) = self.notify_quarantine(&expired) {
            tracing::warn!(error = %format_args!("{error:#}"), "failed to enqueue quarantine notifications");
        }
        let active_tasks = self.store.list_active()?;
        if active_tasks
            .iter()
            .any(|task| task.node.as_deref() == Some(node_name) && task.recovery_pending)
        {
            return Ok(None);
        }
        let allocation = NodeAllocation::from_tasks(&active_tasks, node_name);
        let usage = OwnerUsage::from_tasks(&active_tasks);
        let policy = &self.scheduler_policy;
        let now = crate::now_seconds();
        let available_cpu = node.cpu_total.saturating_sub(allocation.cpus.len() as u32);
        let available_mem = node.memory_bytes.saturating_sub(allocation.memory);
        let available_gpus = node.gpu_total.saturating_sub(allocation.gpus.len() as u32);

        // Candidates eligible for this node, in fair-share order: owners holding fewer
        // resources go first, then submission order.
        let mut candidates: Vec<&Task> = active_tasks
            .iter()
            .filter(|task| task.state == TaskState::Wait)
            .filter(|task| {
                task.spec
                    .requested_node
                    .as_deref()
                    .is_none_or(|name| name == node_name)
            })
            .filter(|task| node_supports_owner(&node, task.owner.as_deref()))
            .filter(|task| fits_node_total(&node, task))
            .collect();
        let is_gpu_node = node.gpu_total > 0;
        candidates.sort_by_key(|task| {
            (
                usage.rank_for_node(task.owner.as_deref(), is_gpu_node),
                task.id,
            )
        });

        let mut ready = Vec::new();
        for task in candidates {
            match self.store.dependency_status(task)? {
                DependencyStatus::Ready => ready.push(task),
                DependencyStatus::Waiting => {}
                DependencyStatus::Blocked(reason) => {
                    if let Some(blocked) = self.store.block(task.id, &reason)?
                        && let Err(error) = self.notify_task_event(&blocked, "fail")
                    {
                        tracing::warn!(task = blocked.id, error = %format_args!("{error:#}"), "failed to enqueue blocked notification");
                    }
                }
            }
        }

        // Fair-share + anti-starvation: walk ready tasks in fair-share order. If a task
        // cannot currently fit AND has waited past the reserve threshold AND this node is
        // its designated reservation target, stop backfilling lower-priority tasks behind it.
        for task in ready {
            if !usage.within_caps(policy, task) {
                continue;
            }
            let fits_now = task.spec.requested_cpu <= available_cpu
                && task.spec.requested_mem_bytes <= available_mem
                && task.spec.requested_gpus <= available_gpus;
            let assigned = if fits_now {
                first_free_range(node.cpu_total, task.spec.requested_cpu, &allocation.cpus).zip(
                    first_free_range(node.gpu_total, task.spec.requested_gpus, &allocation.gpus),
                )
            } else {
                None
            };
            let Some((cpus, gpus)) = assigned else {
                if let Some(threshold) = policy.reserve_after_seconds {
                    let waited = now.saturating_sub(task.created_at.parse().unwrap_or(now));
                    if waited >= threshold
                        && reservation_target_node(task, &online_nodes, &active_tasks)
                            == Some(node_name)
                    {
                        break;
                    }
                }
                continue;
            };
            if let Some(task) = self.store.claim(task.id, node_name, &cpus, &gpus)? {
                if let Err(error) = self.notify_task_event(&task, "begin") {
                    tracing::warn!(task = task.id, error = %format_args!("{error:#}"), "failed to enqueue begin notification");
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
                tracing::warn!(task = task.id, error = %format_args!("{error:#}"), "failed to enqueue completion notification");
            }
        }
        Ok(())
    }

    fn reap_expired(&self) -> Result<()> {
        let expired = self.store.reap_expired(crate::now_seconds())?;
        if let Err(error) = self.notify_quarantine(&expired) {
            tracing::warn!(error = %format_args!("{error:#}"), "failed to enqueue quarantine notifications");
        }
        let now = crate::now_seconds();
        let mut nodes = self.nodes.lock().expect("nodes mutex poisoned");
        for node in nodes.values_mut() {
            let last_seen = node.last_seen.parse::<u64>().unwrap_or(0);
            if node.online && now.saturating_sub(last_seen) > LEASE_SECONDS {
                node.online = false;
            }
        }
        Ok(())
    }
}
