//! TLS for the compute-node TCP channel.
//!
//! Server side: `TRI_TLS_CERT` + `TRI_TLS_KEY` (PEM) enable TLS on the node port.
//! Client side: the server is authenticated either by pinning the SHA-256 fingerprint of
//! its certificate (`TRI_TLS_SERVER_FINGERPRINT`, printed by `tri-server` at startup) or by
//! a CA bundle (`TRI_TLS_CA`, optionally with `TRI_TLS_SERVER_NAME`). Without either, the
//! client speaks plaintext, which is only appropriate on loopback or a trusted encrypted
//! overlay such as WireGuard.

use anyhow::{Context, Result};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, SignatureScheme};
use std::collections::HashMap;
use std::io::Read;
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};

fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// Lowercase colon-separated SHA-256 fingerprint of a DER certificate.
pub fn fingerprint(der: &[u8]) -> String {
    ring::digest::digest(&ring::digest::SHA256, der)
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<Vec<_>>()
        .join(":")
}

fn normalize_fingerprint(raw: &str) -> Result<Vec<u8>> {
    let trimmed = raw.trim();
    let trimmed = if trimmed.len() >= 7 && trimmed[..7].eq_ignore_ascii_case("sha256:") {
        &trimmed[7..]
    } else {
        trimmed
    };
    let hex: String = trimmed.chars().filter(|c| *c != ':').collect();
    anyhow::ensure!(
        hex.len() == 64 && hex.chars().all(|c| c.is_ascii_hexdigit()),
        "TRI_TLS_SERVER_FINGERPRINT must be a SHA-256 fingerprint (64 hex digits, colons optional)"
    );
    (0..32)
        .map(|i| u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).map_err(Into::into))
        .collect()
}

fn load_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let certs = CertificateDer::pem_file_iter(path)
        .with_context(|| format!("reading certificates from {}", path.display()))?
        .collect::<Result<Vec<_>, _>>()
        .with_context(|| format!("parsing certificates in {}", path.display()))?;
    anyhow::ensure!(
        !certs.is_empty(),
        "no certificates found in {}",
        path.display()
    );
    Ok(certs)
}

/// Server TLS configuration from the environment, with the leaf certificate fingerprint.
pub fn server_acceptor_from_env() -> Result<Option<(tokio_rustls::TlsAcceptor, String)>> {
    let cert = std::env::var_os("TRI_TLS_CERT").filter(|v| !v.is_empty());
    let key = std::env::var_os("TRI_TLS_KEY").filter(|v| !v.is_empty());
    match (cert, key) {
        (None, None) => Ok(None),
        (Some(cert), Some(key)) => server_acceptor(Path::new(&cert), Path::new(&key)).map(Some),
        _ => anyhow::bail!("TRI_TLS_CERT and TRI_TLS_KEY must be set together"),
    }
}

pub fn server_acceptor(cert: &Path, key: &Path) -> Result<(tokio_rustls::TlsAcceptor, String)> {
    let certs = load_certs(cert)?;
    let mut key_file = std::fs::File::open(key)
        .with_context(|| format!("opening private key {}", key.display()))?;
    let meta = key_file
        .metadata()
        .with_context(|| format!("inspecting private key {}", key.display()))?;
    anyhow::ensure!(
        meta.is_file(),
        "TRI_TLS_KEY {} must be a regular file",
        key.display()
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        anyhow::ensure!(
            meta.mode() & 0o077 == 0,
            "TRI_TLS_KEY {} must not be accessible by group or others (chmod 600)",
            key.display()
        );
    }
    let mut key_bytes = Vec::new();
    key_file
        .read_to_end(&mut key_bytes)
        .with_context(|| format!("reading private key {}", key.display()))?;
    let key = PrivateKeyDer::from_pem_slice(&key_bytes)
        .with_context(|| format!("parsing private key {}", key.display()))?;
    let fp = fingerprint(&certs[0]);
    let config = rustls::ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .context("building TLS server configuration")?;
    Ok((tokio_rustls::TlsAcceptor::from(Arc::new(config)), fp))
}

#[derive(Debug)]
struct PinnedVerifier {
    pin: Vec<u8>,
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for PinnedVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let actual = ring::digest::digest(&ring::digest::SHA256, end_entity.as_ref());
        if actual.as_ref() == self.pin.as_slice() {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(rustls::Error::General(format!(
                "server certificate fingerprint {} does not match TRI_TLS_SERVER_FINGERPRINT",
                fingerprint(end_entity.as_ref())
            )))
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[derive(Clone)]
pub struct ClientTls {
    pub connector: tokio_rustls::TlsConnector,
    pub server_name: ServerName<'static>,
}

fn env_string_opt(key: &str) -> Result<Option<String>> {
    match std::env::var_os(key) {
        None => Ok(None),
        Some(raw) => {
            let value = raw
                .into_string()
                .map_err(|_| anyhow::anyhow!("{key} is not valid UTF-8"))?;
            let trimmed = value.trim();
            Ok((!trimmed.is_empty()).then(|| trimmed.to_owned()))
        }
    }
}

fn client_tls_from_env(addr: &str) -> Result<Option<ClientTls>> {
    let pin = env_string_opt("TRI_TLS_SERVER_FINGERPRINT")?;
    let ca = std::env::var_os("TRI_TLS_CA").filter(|v| !v.is_empty());
    let host = addr
        .rsplit_once(':')
        .map(|(host, _)| host)
        .unwrap_or(addr)
        .trim_start_matches('[')
        .trim_end_matches(']');
    let name = env_string_opt("TRI_TLS_SERVER_NAME")?.unwrap_or_else(|| host.to_owned());
    client_tls_config(pin.as_deref(), ca.as_deref().map(Path::new), &name)
}

/// Build client TLS settings: a pinned fingerprint takes precedence over a CA bundle.
pub fn client_tls_config(
    pin: Option<&str>,
    ca: Option<&Path>,
    server_name: &str,
) -> Result<Option<ClientTls>> {
    if pin.is_none() && ca.is_none() {
        return Ok(None);
    }
    let server_name = ServerName::try_from(server_name.to_owned())
        .with_context(|| format!("invalid TLS server name {server_name:?}"))?;
    let builder = rustls::ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()?;
    let config = match (pin, ca) {
        (None, None) => unreachable!(),
        (Some(pin), _) => builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(PinnedVerifier {
                pin: normalize_fingerprint(pin)?,
                provider: provider(),
            }))
            .with_no_client_auth(),
        (None, Some(ca)) => {
            let mut roots = rustls::RootCertStore::empty();
            for cert in load_certs(ca)? {
                roots.add(cert).context("adding TRI_TLS_CA certificate")?;
            }
            builder.with_root_certificates(roots).with_no_client_auth()
        }
    };
    Ok(Some(ClientTls {
        connector: tokio_rustls::TlsConnector::from(Arc::new(config)),
        server_name,
    }))
}

type ClientTlsCache = Mutex<HashMap<String, std::result::Result<Option<ClientTls>, String>>>;

/// Cached client TLS settings keyed by the server address.
pub fn client_tls(addr: &str) -> Result<Option<ClientTls>> {
    static CACHE: OnceLock<ClientTlsCache> = OnceLock::new();
    let cache = CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    let mut map = cache.lock().unwrap_or_else(|e| e.into_inner());
    let entry = map
        .entry(addr.to_owned())
        .or_insert_with(|| client_tls_from_env(addr).map_err(|e| format!("{e:#}")));
    match entry {
        Ok(tls) => Ok(tls.clone()),
        Err(message) => anyhow::bail!("TLS configuration error: {message}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fingerprints_accept_colon_and_plain_forms() {
        let fp = fingerprint(b"example");
        assert_eq!(fp.len(), 32 * 3 - 1);
        let plain = fp.replace(':', "");
        assert_eq!(
            normalize_fingerprint(&fp).unwrap(),
            normalize_fingerprint(&plain).unwrap()
        );
        assert_eq!(
            normalize_fingerprint(&format!("sha256:{}", fp.to_uppercase())).unwrap(),
            normalize_fingerprint(&plain).unwrap()
        );
        assert_eq!(
            normalize_fingerprint(&format!("SHA256:{}", fp.to_uppercase())).unwrap(),
            normalize_fingerprint(&plain).unwrap()
        );
        assert!(normalize_fingerprint("abc").is_err());
        // Plaintext mode (no pin, no CA) must not reject internal hostnames containing '_'.
        assert!(
            client_tls_config(None, None, "internal_host")
                .unwrap()
                .is_none()
        );
    }

    fn openssl_cert(dir: &Path) -> Option<(std::path::PathBuf, std::path::PathBuf)> {
        let cert = dir.join("cert.pem");
        let key = dir.join("key.pem");
        let status = std::process::Command::new("openssl")
            .args([
                "req",
                "-x509",
                "-newkey",
                "ec",
                "-pkeyopt",
                "ec_paramgen_curve:prime256v1",
            ])
            .args(["-nodes", "-days", "1", "-subj", "/CN=tri-test"])
            .args(["-addext", "subjectAltName=DNS:tri-test"])
            .arg("-keyout")
            .arg(&key)
            .arg("-out")
            .arg(&cert)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .ok()?;
        if !status.success() {
            return None;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600));
        }
        Some((cert, key))
    }

    #[tokio::test]
    async fn pinned_fingerprint_accepts_matching_server_and_rejects_others() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let dir = std::env::temp_dir().join(format!("tri-tls-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let Some((cert, key)) = openssl_cert(&dir) else {
            eprintln!("openssl unavailable; skipping TLS end-to-end test");
            return;
        };
        let (acceptor, fp) = server_acceptor(&cert, &key).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o640)).unwrap();
            assert!(
                server_acceptor(&cert, &key).is_err(),
                "group-readable private key must be rejected"
            );
            std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
        }

        for (pin, should_connect) in [(fp.clone(), true), (fingerprint(b"other"), false)] {
            let client = client_tls_config(Some(&pin), None, "any-name")
                .unwrap()
                .unwrap();
            let (client_io, server_io) = tokio::io::duplex(16 * 1024);
            let acceptor = acceptor.clone();
            let server = tokio::spawn(async move {
                let mut stream = acceptor.accept(server_io).await?;
                let mut buf = [0u8; 4];
                stream.read_exact(&mut buf).await?;
                stream.write_all(&buf).await?;
                stream.flush().await?;
                std::io::Result::Ok(())
            });
            let result = async {
                let mut stream = client
                    .connector
                    .connect(client.server_name.clone(), client_io)
                    .await?;
                stream.write_all(b"ping").await?;
                stream.flush().await?;
                let mut buf = [0u8; 4];
                stream.read_exact(&mut buf).await?;
                std::io::Result::Ok(buf)
            }
            .await;
            if should_connect {
                assert_eq!(&result.unwrap(), b"ping");
                server.await.unwrap().unwrap();
            } else {
                assert!(result.is_err(), "mismatched pin must be rejected");
                let _ = server.await;
            }
        }

        // CA mode verifies the certificate chain and the server name.
        let ca_client = client_tls_config(None, Some(&cert), "wrong-name")
            .unwrap()
            .unwrap();
        let (client_io, server_io) = tokio::io::duplex(16 * 1024);
        let acceptor2 = acceptor.clone();
        let server = tokio::spawn(async move { acceptor2.accept(server_io).await.map(|_| ()) });
        assert!(
            ca_client
                .connector
                .connect(ca_client.server_name.clone(), client_io)
                .await
                .is_err(),
            "CA verification must reject a name mismatch"
        );
        let _ = server.await;
        std::fs::remove_dir_all(dir).unwrap();
    }
}
