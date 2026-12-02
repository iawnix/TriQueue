# Two-node example

A complete layout for two Linux hosts under one account: the **server host** runs
`tri-server` and a compute client, the **peer host** runs a second compute client,
and both see job data at the same path through NFS. Services are user-level
(`systemctl --user`) and binaries are expected at `~/.cargo/bin`
(`cargo install --path . --locked --bins`).

| File | Purpose |
| --- | --- |
| `setup-server-host.sh` | NFS exports, firewall, TLS certificate, per-node tokens, server + client services |
| `setup-peer-host.sh` | NFS mounts and the peer's client service |
| `exports.example`, `fstab.example` | What the scripts add to `/etc/exports` and `/etc/fstab` |

```bash
# On the server host
SERVER_IP=192.0.2.10 PEER_IP=192.0.2.11 NODE_CPUS=24 NODE_MEMORY=31G \
  bash deploy/examples/two-node/setup-server-host.sh

# On the peer host, using the fingerprint the first script printed and the peer's
# token from ~/.config/tri/node-tokens on the server host (copy it over ssh)
SERVER_IP=192.0.2.10 PEER_IP=192.0.2.11 NODE_CPUS=8 NODE_MEMORY=23G \
  TRI_TLS_SERVER_FINGERPRINT=… TRI_NODE_TOKEN=… \
  bash deploy/examples/two-node/setup-peer-host.sh
```

The scripts use `sudo` to change host settings (`/etc/exports`, `/etc/fstab`,
firewalld, lingering). Read them before running, and adapt paths and resources
to your hosts. For multi-user clusters use the system services described in the
[deployment guide](../../../docs/deployment.md) instead.

Upgrading an existing installation that used a shared `TRI_AUTH_TOKEN`: keep it
in `server.env` while you roll out per-node tokens and TLS, update every client,
then remove it.
