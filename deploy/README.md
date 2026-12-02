# Deployment files

For a new installation, follow the [deployment guide](../docs/deployment.md)
and choose the system-managed service templates in [`system/`](system/)
(`tri-server.service` running as the low-privilege `tri` user for multi-user
Unix socket + SMTP, and `tri-client.service` for resource enforcement and
single- or multi-user execution).
[`install-system-server.sh`](install-system-server.sh) installs `tri-server`
and `tri`, and [`install-system-client.sh`](install-system-client.sh) installs
the system compute client (single-user or `--multi-user`) after a successful
runtime check. User service templates in [`user/`](user/) require delegated
controllers and effective device policies.

`gen-tls-cert.sh` creates a self-signed certificate for the node port and prints
the fingerprint clients pin with `TRI_TLS_SERVER_FINGERPRINT`.

## Examples

[`examples/two-node/`](examples/two-node/README.md) is a parameterized two-host
layout (shared NFS storage, user-level services, TLS, and per-node tokens).
Read and adapt it before running it on your hosts.
