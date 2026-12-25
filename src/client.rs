use crate::protocol::{PROTOCOL_VERSION, Request, Response};
use crate::{socket_path, tcp_addr};
use anyhow::{Context, Result};
use std::io::{Error, ErrorKind};
use std::path::PathBuf;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpStream, UnixStream};

fn local_socket_candidates(explicit: Option<PathBuf>, preferred: PathBuf) -> Vec<PathBuf> {
    if let Some(socket) = explicit {
        return vec![socket];
    }

    let system_socket = PathBuf::from("/run/tri/server.sock");
    if preferred == system_socket {
        vec![preferred]
    } else {
        vec![preferred, system_socket]
    }
}

fn should_try_next_socket(error: &Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::NotFound | ErrorKind::ConnectionRefused
    )
}

async fn connect_local_socket(candidates: &[PathBuf]) -> Result<UnixStream> {
    let mut failures = Vec::with_capacity(candidates.len());

    for (index, socket) in candidates.iter().enumerate() {
        match UnixStream::connect(socket).await {
            Ok(stream) => return Ok(stream),
            Err(error) => {
                failures.push(format!("{}: {error}", socket.display()));
                if index + 1 < candidates.len() && should_try_next_socket(&error) {
                    continue;
                }
                anyhow::bail!(
                    "connecting to local tri-server socket failed; tried {}",
                    failures.join("; ")
                );
            }
        }
    }

    unreachable!("local socket candidates cannot be empty")
}

fn node_auth_token() -> Option<String> {
    std::env::var("TRI_NODE_TOKEN")
        .ok()
        .filter(|token| !token.trim().is_empty())
        .or_else(|| {
            std::env::var("TRI_AUTH_TOKEN")
                .ok()
                .filter(|token| !token.trim().is_empty())
        })
}

pub async fn local(request: &Request) -> Result<Response> {
    let explicit = std::env::var_os("TRI_SOCKET")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from);
    let candidates = if let Some(socket) = explicit {
        vec![socket]
    } else {
        local_socket_candidates(None, socket_path())
    };
    let stream = connect_local_socket(&candidates).await?;
    tokio::time::timeout(
        std::time::Duration::from_secs(20),
        exchange_with_token(stream, request, None),
    )
    .await
    .context("server request timed out after 20 seconds")?
}

pub async fn tcp(request: &Request) -> Result<Response> {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let addr = tcp_addr();
        let tls = crate::tls::client_tls(&addr)?;
        let stream = TcpStream::connect(&addr)
            .await
            .with_context(|| format!("connecting to {addr}"))?;
        match tls {
            Some(tls) => {
                let stream = tls
                    .connector
                    .connect(tls.server_name.clone(), stream)
                    .await
                    .with_context(|| format!("TLS handshake with {addr}"))?;
                exchange_with_token(stream, request, node_auth_token()).await
            }
            None => {
                let is_root = unsafe { libc::geteuid() == 0 };
                let insecure_ok = std::env::var("TRI_ALLOW_INSECURE_TRANSPORT")
                    .ok()
                    .is_some_and(|v| matches!(v.trim(), "1" | "true" | "yes"));
                if is_root && !insecure_ok {
                    let peer_ip = stream
                        .peer_addr()
                        .context("inspecting connected server address")?
                        .ip();
                    anyhow::ensure!(
                        peer_ip.is_loopback(),
                        "refusing plaintext connection from root client to non-loopback peer {peer_ip} ({addr}); configure TLS or set TRI_ALLOW_INSECURE_TRANSPORT=1"
                    );
                }
                exchange_with_token(stream, request, node_auth_token()).await
            }
        }
    })
    .await
    .context("server request timed out after 5 seconds")?
}

pub async fn exchange<S>(stream: S, request: &Request) -> Result<Response>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    exchange_with_token(stream, request, node_auth_token()).await
}

pub async fn exchange_with_token<S>(
    mut stream: S,
    request: &Request,
    auth_token: Option<String>,
) -> Result<Response>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let hello = serde_json::to_string(&Request::Hello {
        protocol_version: PROTOCOL_VERSION,
        auth_token,
    })? + "\n";
    let message = serde_json::to_string(request)? + "\n";
    stream.write_all(hello.as_bytes()).await?;
    stream.write_all(message.as_bytes()).await?;
    stream.flush().await?;
    let mut reader = BufReader::new(stream);
    let response = read_response(&mut reader).await?;
    match response {
        Response::Hello {
            protocol_version, ..
        } => {
            anyhow::ensure!(
                protocol_version == PROTOCOL_VERSION,
                "protocol version mismatch: server={protocol_version}, client={PROTOCOL_VERSION}"
            );
        }
        Response::Error(api_error) => return Err(anyhow::Error::new(api_error)),
        _ => anyhow::bail!("server did not return a protocol hello"),
    }
    let response = read_response(&mut reader).await?;
    if let Response::Error(api_error) = response {
        return Err(anyhow::Error::new(api_error));
    }
    Ok(response)
}

const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

async fn read_response<R>(reader: &mut BufReader<R>) -> Result<Response>
where
    R: tokio::io::AsyncRead + Unpin,
{
    let mut buf = Vec::new();
    let mut found_newline = false;
    while !found_newline {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            break;
        }
        let (take, hit_newline) = match available.iter().position(|&b| b == b'\n') {
            Some(pos) => (pos + 1, true),
            None => (available.len(), false),
        };
        anyhow::ensure!(
            buf.len() + take <= MAX_RESPONSE_BYTES,
            "response exceeds maximum size of {MAX_RESPONSE_BYTES} bytes"
        );
        buf.extend_from_slice(&available[..take]);
        reader.consume(take);
        found_newline = hit_newline;
    }
    anyhow::ensure!(
        !buf.is_empty(),
        "server closed the connection without a response"
    );
    // 0x15/0x16 are TLS alert/handshake records: the server expects TLS.
    anyhow::ensure!(
        !matches!(buf.first(), Some(0x15 | 0x16)),
        "the server requires TLS; set TRI_TLS_SERVER_FINGERPRINT (printed by tri-server at startup) or TRI_TLS_CA"
    );
    let line = std::str::from_utf8(&buf).context("response is not valid UTF-8")?;
    serde_json::from_str(line.trim()).context("invalid response from server")
}

#[cfg(test)]
mod tests {
    use super::{connect_local_socket, local_socket_candidates, should_try_next_socket};
    use std::io::{Error, ErrorKind};
    use std::path::PathBuf;
    use tokio::net::UnixListener;

    #[test]
    fn explicit_socket_is_authoritative() {
        let candidates = local_socket_candidates(
            Some(PathBuf::from("/custom/tri.sock")),
            PathBuf::from("/run/user/1000/tri/server.sock"),
        );

        assert_eq!(candidates, vec![PathBuf::from("/custom/tri.sock")]);
    }

    #[test]
    fn default_socket_falls_back_to_system_socket() {
        let candidates =
            local_socket_candidates(None, PathBuf::from("/run/user/1000/tri/server.sock"));

        assert_eq!(
            candidates,
            vec![
                PathBuf::from("/run/user/1000/tri/server.sock"),
                PathBuf::from("/run/tri/server.sock"),
            ]
        );
    }

    #[test]
    fn system_socket_is_not_duplicated() {
        let candidates = local_socket_candidates(None, PathBuf::from("/run/tri/server.sock"));

        assert_eq!(candidates, vec![PathBuf::from("/run/tri/server.sock")]);
    }

    #[test]
    fn only_missing_or_refused_sockets_trigger_fallback() {
        assert!(should_try_next_socket(&Error::from(ErrorKind::NotFound)));
        assert!(should_try_next_socket(&Error::from(
            ErrorKind::ConnectionRefused
        )));
        assert!(!should_try_next_socket(&Error::from(ErrorKind::WouldBlock)));
        assert!(!should_try_next_socket(&Error::from(
            ErrorKind::PermissionDenied
        )));
    }

    #[tokio::test]
    async fn stale_socket_falls_back_to_live_socket() {
        let root =
            std::env::temp_dir().join(format!("tri-client-socket-fallback-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let stale = root.join("stale.sock");
        let live = root.join("live.sock");

        {
            let listener = UnixListener::bind(&stale).unwrap();
            drop(listener);
        }
        let listener = UnixListener::bind(&live).unwrap();
        let accept = tokio::spawn(async move { listener.accept().await.unwrap() });

        let stream = connect_local_socket(&[stale, live]).await.unwrap();
        drop(stream);
        let _ = accept.await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }
}
