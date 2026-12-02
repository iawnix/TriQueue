use super::Caller;
use super::Server;
use crate::protocol::{ApiError, PROTOCOL_VERSION, Request, Response};
use anyhow::{Context, Result};
use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[derive(Debug, Clone, Copy)]
pub(super) enum PeerKind {
    Unix(u32),
    Tcp,
}

pub(super) const MAX_CONCURRENT_UNIX_CONNECTIONS: usize = 128;
pub(super) const MAX_CONCURRENT_TCP_CONNECTIONS: usize = 128;
/// Per-source caps so one host or local account cannot exhaust the global pools.
pub(super) const MAX_CONNECTIONS_PER_TCP_PEER: usize = 16;
pub(super) const MAX_CONNECTIONS_PER_UID: usize = 32;
/// Whole-handshake deadline (TLS + hello + authentication). A per-read timeout alone
/// lets a slow client hold a slot indefinitely by trickling bytes.
pub(super) const HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Compute-node TCP authentication.
///
/// `shared` is the legacy cluster-wide token (`TRI_NODE_TOKEN` / `TRI_AUTH_TOKEN`).
/// `per_node` comes from `TRI_NODE_TOKENS_FILE` (`<node-name> <token>` per line); a node
/// authenticated this way may only act under its own name.
#[derive(Debug, Default, Clone)]
pub struct NodeAuth {
    pub shared: Option<String>,
    pub per_node: Vec<(String, String)>,
}

impl NodeAuth {
    #[cfg(test)]
    pub fn shared(token: Option<String>) -> Self {
        Self {
            shared: token,
            per_node: Vec::new(),
        }
    }

    pub fn from_env() -> Result<Self> {
        let shared = std::env::var("TRI_NODE_TOKEN")
            .ok()
            .filter(|token| !token.trim().is_empty())
            .or_else(|| {
                std::env::var("TRI_AUTH_TOKEN")
                    .ok()
                    .filter(|token| !token.trim().is_empty())
            });
        let per_node = match std::env::var_os("TRI_NODE_TOKENS_FILE").filter(|v| !v.is_empty()) {
            Some(path) => load_node_tokens(std::path::Path::new(&path))?,
            None => Vec::new(),
        };
        Ok(Self { shared, per_node })
    }

    pub fn is_enabled(&self) -> bool {
        self.shared.is_some() || !self.per_node.is_empty()
    }

    /// `None` = rejected; `Some(None)` = unbound node; `Some(Some(name))` = bound node.
    pub fn authenticate(&self, presented: Option<&str>) -> Option<Option<String>> {
        if !self.is_enabled() {
            return Some(None);
        }
        let presented = presented.unwrap_or("").as_bytes();
        // Compare against every entry so timing does not reveal which entry matched.
        let mut matched = None;
        for (name, token) in &self.per_node {
            if constant_time_eq(token.as_bytes(), presented) && matched.is_none() {
                matched = Some(Some(name.clone()));
            }
        }
        if let Some(shared) = &self.shared
            && constant_time_eq(shared.as_bytes(), presented)
            && matched.is_none()
        {
            matched = Some(None);
        }
        matched
    }
}

pub(super) fn load_node_tokens(path: &std::path::Path) -> Result<Vec<(String, String)>> {
    use std::io::Read;
    use std::os::unix::fs::MetadataExt;
    let mut file = std::fs::File::open(path)
        .with_context(|| format!("opening TRI_NODE_TOKENS_FILE {}", path.display()))?;
    let meta = file
        .metadata()
        .with_context(|| format!("inspecting TRI_NODE_TOKENS_FILE {}", path.display()))?;
    anyhow::ensure!(
        meta.is_file(),
        "TRI_NODE_TOKENS_FILE {} must be a regular file",
        path.display()
    );
    anyhow::ensure!(
        meta.mode() & 0o077 == 0,
        "TRI_NODE_TOKENS_FILE {} must not be accessible by group or others (chmod 600)",
        path.display()
    );
    let mut content = String::new();
    file.read_to_string(&mut content)
        .with_context(|| format!("reading TRI_NODE_TOKENS_FILE {}", path.display()))?;
    let mut entries: Vec<(String, String)> = Vec::new();
    for (index, line) in content.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut parts = line.split_whitespace();
        let (Some(name), Some(token), None) = (parts.next(), parts.next(), parts.next()) else {
            anyhow::bail!(
                "{}:{}: expected '<node-name> <token>'",
                path.display(),
                index + 1
            );
        };
        anyhow::ensure!(
            token.len() >= 32,
            "{}:{}: token for {name:?} is too short (use at least 32 characters, e.g. openssl rand -hex 32)",
            path.display(),
            index + 1
        );
        anyhow::ensure!(
            !entries.iter().any(|(n, t)| n == name || t == token),
            "{}:{}: duplicate node name or token",
            path.display(),
            index + 1
        );
        entries.push((name.to_owned(), token.to_owned()));
    }
    anyhow::ensure!(
        !entries.is_empty(),
        "TRI_NODE_TOKENS_FILE {} contains no node token entries",
        path.display()
    );
    Ok(entries)
}

/// Counts open connections per key and releases the slot on drop.
pub(super) struct PeerLimiter<K: Eq + Hash + Clone> {
    counts: Arc<Mutex<HashMap<K, usize>>>,
    max: usize,
}

impl<K: Eq + Hash + Clone> Clone for PeerLimiter<K> {
    fn clone(&self) -> Self {
        Self {
            counts: self.counts.clone(),
            max: self.max,
        }
    }
}

pub(super) struct PeerGuard<K: Eq + Hash + Clone> {
    counts: Arc<Mutex<HashMap<K, usize>>>,
    key: K,
}

impl<K: Eq + Hash + Clone> PeerLimiter<K> {
    pub(super) fn new(max: usize) -> Self {
        Self {
            counts: Arc::new(Mutex::new(HashMap::new())),
            max,
        }
    }

    pub(super) fn try_acquire(&self, key: K) -> Option<PeerGuard<K>> {
        let mut counts = self.counts.lock().unwrap_or_else(|e| e.into_inner());
        let count = counts.entry(key.clone()).or_insert(0);
        if *count >= self.max {
            return None;
        }
        *count += 1;
        Some(PeerGuard {
            counts: self.counts.clone(),
            key,
        })
    }
}

impl<K: Eq + Hash + Clone> Drop for PeerGuard<K> {
    fn drop(&mut self) {
        let mut counts = self.counts.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(count) = counts.get_mut(&self.key) {
            *count -= 1;
            if *count == 0 {
                counts.remove(&self.key);
            }
        }
    }
}

pub(super) fn validate_tcp_bind_security(
    addr: std::net::SocketAddr,
    has_token: bool,
    allow_unauthenticated: bool,
) -> Result<()> {
    if !has_token && !addr.ip().is_loopback() && !allow_unauthenticated {
        anyhow::bail!(
            "refusing to bind unauthenticated TCP listener on non-loopback address {addr}; set TRI_NODE_TOKEN or TRI_NODE_TOKENS_FILE (or set TRI_ALLOW_UNAUTHENTICATED_TCP=1 to override)"
        );
    }
    Ok(())
}

pub(super) fn parse_socket_mode() -> Result<u32> {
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

/// Run a synchronous (SQLite-backed) handler on the blocking pool so request handling
/// never stalls the async runtime's worker threads.
async fn run_blocking<T, F>(f: F) -> Result<T>
where
    F: FnOnce() -> Result<T> + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|error| anyhow::anyhow!("request handler panicked: {error}"))?
}

/// Read the hello and authenticate. Returns `None` after replying with an error.
async fn handshake<R, W>(
    server: &Server,
    reader: &mut BufReader<R>,
    writer: &mut W,
    peer: PeerKind,
    auth: &NodeAuth,
) -> Result<Option<Caller>>
where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    let Some(first_request) = read_request(reader).await? else {
        return Ok(None);
    };
    let Request::Hello {
        protocol_version,
        auth_token,
    } = first_request
    else {
        write_response(
            writer,
            &Response::Error(ApiError::invalid_request(
                "protocol hello required as the first request",
            )),
        )
        .await?;
        return Ok(None);
    };
    if protocol_version != PROTOCOL_VERSION {
        write_response(
            writer,
            &Response::Error(ApiError::invalid_request(format!(
                "protocol version mismatch: client={protocol_version}, server={PROTOCOL_VERSION}"
            ))),
        )
        .await?;
        return Ok(None);
    }
    let caller = match peer {
        PeerKind::Tcp => match auth.authenticate(auth_token.as_deref()) {
            Some(bound) => Caller::Node(bound),
            None => {
                write_response(
                    writer,
                    &Response::Error(ApiError::permission_denied("authentication failed")),
                )
                .await?;
                return Ok(None);
            }
        },
        PeerKind::Unix(uid) => {
            let server = server.clone();
            match run_blocking(move || server.authenticate_unix_uid(uid)).await {
                Ok(caller) => caller,
                Err(error) => {
                    write_response(writer, &Response::Error(classify_error(&error))).await?;
                    return Ok(None);
                }
            }
        }
    };
    write_response(
        writer,
        &Response::Hello {
            protocol_version: PROTOCOL_VERSION,
            capabilities: server.server_capabilities(auth.is_enabled()),
        },
    )
    .await?;
    Ok(Some(caller))
}

pub(super) async fn handle_stream<S>(
    server: Server,
    stream: S,
    peer: PeerKind,
    auth: Arc<NodeAuth>,
) -> Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    handle_stream_with_deadline(
        server,
        stream,
        peer,
        auth,
        tokio::time::Instant::now() + HANDSHAKE_TIMEOUT,
    )
    .await
}

pub(super) async fn handle_stream_with_deadline<S>(
    server: Server,
    stream: S,
    peer: PeerKind,
    auth: Arc<NodeAuth>,
    handshake_deadline: tokio::time::Instant,
) -> Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let (reader, mut writer) = tokio::io::split(stream);
    let mut reader = BufReader::new(reader);
    let caller = tokio::time::timeout_at(
        handshake_deadline,
        handshake(&server, &mut reader, &mut writer, peer, &auth),
    )
    .await
    .context("handshake timed out")??;
    let Some(caller) = caller else {
        return Ok(());
    };
    while let Some(request) = read_request(&mut reader).await? {
        let response = match request {
            Request::UserTestMail { recipient } => {
                match server.handle_test_mail(&caller, recipient).await {
                    Ok(response) => response,
                    Err(error) => Response::Error(classify_error(&error)),
                }
            }
            other => {
                let server = server.clone();
                let caller = caller.clone();
                match run_blocking(move || server.handle_as(&caller, other)).await {
                    Ok(response) => response,
                    Err(error) => Response::Error(classify_error(&error)),
                }
            }
        };
        write_response(&mut writer, &response).await?;
    }
    Ok(())
}

/// Errors that should reach clients with a specific code are constructed as [`ApiError`]
/// at their source (see `api_ensure!`/`api_bail!`); anything else is an internal error.
pub(super) fn classify_error(error: &anyhow::Error) -> ApiError {
    match error.downcast_ref::<ApiError>() {
        Some(api) => api.clone(),
        None => ApiError::internal(format!("{error:#}")),
    }
}

pub(super) const MAX_REQUEST_BYTES: usize = 1024 * 1024;
pub(super) const STREAM_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
pub(super) const STREAM_WRITE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);
const MAX_CONSECUTIVE_EMPTY_LINES: usize = 8;

pub(super) fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    let left_hash = ring::digest::digest(&ring::digest::SHA256, left);
    let right_hash = ring::digest::digest(&ring::digest::SHA256, right);
    let mut diff = 0u8;
    for (&a, &b) in left_hash.as_ref().iter().zip(right_hash.as_ref().iter()) {
        diff |= std::hint::black_box(a ^ b);
    }
    diff == 0 && left.len() == right.len()
}

pub(super) async fn read_request<R>(reader: &mut BufReader<R>) -> Result<Option<Request>>
where
    R: tokio::io::AsyncRead + Unpin,
{
    let deadline = tokio::time::Instant::now() + STREAM_READ_TIMEOUT;
    let mut empty_lines = 0usize;
    loop {
        let mut buf = Vec::new();
        let mut found_newline = false;
        while !found_newline {
            let available = match tokio::time::timeout_at(deadline, reader.fill_buf())
                .await
                .context("request read timed out")?
            {
                Ok(available) => available,
                // TLS peers commonly close without close_notify once they have their
                // response; between requests that is an ordinary end of stream.
                Err(error)
                    if error.kind() == std::io::ErrorKind::UnexpectedEof && buf.is_empty() =>
                {
                    return Ok(None);
                }
                Err(error) => return Err(error.into()),
            };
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
            empty_lines += 1;
            anyhow::ensure!(
                empty_lines <= MAX_CONSECUTIVE_EMPTY_LINES,
                "too many consecutive empty lines"
            );
            continue;
        }
        return Ok(Some(
            serde_json::from_str(line.trim()).context("invalid request")?,
        ));
    }
}

pub(super) async fn write_response<W>(writer: &mut W, response: &Response) -> Result<()>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    let payload = serde_json::to_string(response)? + "\n";
    tokio::time::timeout(STREAM_WRITE_TIMEOUT, async {
        writer.write_all(payload.as_bytes()).await?;
        writer.flush().await
    })
    .await
    .context("response write timed out")??;
    Ok(())
}
