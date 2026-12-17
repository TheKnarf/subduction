# Subduction CLI

> [!CAUTION]
> This is an early release preview. It has a very unstable API. No guarantees are given. DO NOT use for production use cases at this time. USE AT YOUR OWN RISK.

## Overview

The Subduction CLI runs a document sync server with four transport layers:

- **WebSocket** — browser-compatible, enabled by default
- **HTTP Long Poll** — fallback for restrictive networks, enabled by default
- **Iroh (QUIC)** — NAT-traversing P2P via [iroh](https://iroh.computer), opt-in
- **Veilid** — anonymous P2P over [Veilid](https://veilid.com) private routes, opt-in (cargo feature `veilid`, enabled by default)

## Installation

<details>
<summary><h3>Using Nix</h3></summary>

```bash
# Run directly without installing
nix run github:inkandswitch/subduction -- --help

# Install to your profile
nix profile install github:inkandswitch/subduction

# Then run
subduction_cli server --socket 0.0.0.0:8080 --ephemeral-key
```

#### Adding to a Flake

```nix
{
  inputs.subduction.url = "github:inkandswitch/subduction";

  outputs = { nixpkgs, subduction, ... }: {
    # NixOS
    nixosConfigurations.myhost = nixpkgs.lib.nixosSystem {
      modules = [{
        environment.systemPackages = [
          subduction.packages.x86_64-linux.default
        ];
      }];
    };

    # Home Manager
    homeConfigurations.myuser = home-manager.lib.homeManagerConfiguration {
      modules = [{
        home.packages = [
          subduction.packages.x86_64-linux.default
        ];
      }];
    };
  };
}
```

</details>

### Using Cargo

```bash
# Build from source
cargo build --release

# Run
./target/release/subduction_cli --help
```

## Key Management

The server requires an **Ed25519 signing key seed** (32 bytes). The seed is used to deterministically derive both the signing key and the public verifying key. The verifying key becomes the server's **peer ID**.

### Generating a Key

Any source of 32 cryptographically random bytes works. The CLI accepts either 64 hex characters or 32 raw bytes.

```bash
# OpenSSL
openssl rand -hex 32

# /dev/urandom
head -c 32 /dev/urandom | xxd -p -c 64

# Python
python3 -c "import secrets; print(secrets.token_hex(32))"
```

### Providing the Key

| Flag | Description |
|------|-------------|
| `--key-seed <HEX>` | 64 hex characters on the command line |
| `--key-file <PATH>` | Path to a file containing 64 hex characters or 32 raw bytes |
| `--ephemeral-key` | Generate a random key (lost on restart) |

These are mutually exclusive. Exactly one must be provided.

`--key-file` is recommended for production. The file must contain either:
- 64 hex characters (with optional trailing newline), or
- Exactly 32 raw bytes

```bash
# Create a persistent key file
openssl rand -hex 32 > /var/lib/subduction/key
chmod 600 /var/lib/subduction/key

# Start with key file
subduction_cli server --key-file /var/lib/subduction/key
```

> [!WARNING]
> The key seed is equivalent to a private key. Do not commit it to version control or expose it in logs.

## Commands

### `server`

Start a Subduction sync node.

```bash
subduction_cli server --socket 0.0.0.0:8080 --key-file ./key
```

#### General Options

| Flag | Default | Description |
|------|---------|-------------|
| `-s, --socket <ADDR>` | `0.0.0.0:8080` | Socket address to bind to |
| `-d, --data-dir <PATH>` | `./data` | Data directory for filesystem storage |
| `-t, --timeout <SECS>` | `5` | Request timeout in seconds |
| `--handshake-max-drift <SECS>` | `600` | Maximum clock drift allowed during handshake |
| `--service-name <NAME>` | socket address | Service name for discovery mode handshake |
| `--max-message-size <BYTES>` | `52428800` (50 MB) | Maximum WebSocket message size |

#### Transport Options

| Flag | Default | Description |
|------|---------|-------------|
| `--websocket` | enabled | Enable the WebSocket transport |
| `--longpoll` | enabled | Enable the HTTP long-poll transport |
| `--iroh` | disabled | Enable the Iroh (QUIC) transport |
| `--veilid` | disabled | Enable the Veilid transport (requires the `veilid` cargo feature) |

At least one transport must be enabled.

#### Contact Card Endpoint

With keyhive auth enabled (the default), clients can send a request to `GET /keyhive/contact-card` for the bytes of the server's keyhive contact card. The server generates a new contact card at startup. If keyhive auth is disabled (`--auth open`), this route responds with a 404.

#### WebSocket Peer Options

| Flag | Description |
|------|-------------|
| `--ws-peer <URL>` | WebSocket peer URL to connect to on startup (repeatable) |

#### Iroh Peer Options

| Flag | Description |
|------|-------------|
| `--iroh-peer <NODE_ID>` | Iroh peer node ID to connect to (z32-encoded, repeatable) |
| `--iroh-peer-addr <IP:PORT>` | Direct address hint for iroh peers (repeatable) |
| `--iroh-direct-only` | Skip relay servers, direct connections only |
| `--iroh-relay-url <URL>` | Route through a specific relay instead of the public default |

By default, iroh routes traffic through [iroh's public relay infrastructure](https://iroh.computer) for NAT traversal. Use `--iroh-direct-only` for LAN-only deployments, or `--iroh-relay-url` to point at a self-hosted [`iroh-relay`](https://docs.rs/iroh-relay) instance.

#### Veilid Options

| Flag | Default | Description |
|------|---------|-------------|
| `--veilid-peer <ADDRESS>` | | Veilid peer to keep connected to: its stable DHT address (`VLD0:...`) or a raw route blob (base64 URL-safe, no padding); repeatable |
| `--veilid-data-dir <PATH>` | `<data-dir>/veilid` | Directory for Veilid's table, protected, and block stores |
| `--veilid-namespace <NAME>` | | Veilid namespace, to isolate this node's Veilid storage from other Veilid programs |

Veilid peers are not addressed by public keys or socket addresses, but by **private routes**. A route blob names one allocation of a node's private route, so it changes on route churn (relays change) and on every restart. The server therefore also publishes its current route blob into a Veilid DHT record it owns and rewrites it whenever the route changes. The record key is the server's **stable address**: its owner keypair is kept in Veilid's table store under `--veilid-data-dir`, so the address stays the same across route changes and restarts as long as that directory (and `--veilid-namespace`) is kept. On startup the server logs both and writes them to the ready file:

- `veilid_address=VLD0:...`: the stable address. Give this to peers as their `--veilid-peer`. It is written once the current route is readable at it, which the server waits up to 2 minutes for. If publishing takes longer, the line is left out and the address is logged once it is published.
- `veilid_route=<base64>`: the current route blob. It still works as a `--veilid-peer` (as in earlier versions) but goes stale once the route changes.

Anyone who has either value can open Veilid sessions to the server (they still have to pass the Subduction handshake), so share them like you would share the route blob.

Each `--veilid-peer` gets a reconnect supervisor. It dials the peer, resolving a DHT address to the peer's current route on every attempt. It then adds the connection, waits until the connection closes, and dials again. Delays between attempts start at 1 s and double up to 60 s. A connection that lived at least 60 s resets the delay to 1 s. A failed dial, including the first one, is logged and retried and never stops the server. While a connection is up, `subduction_veilid` rides out route churn itself: it re-imports the peer's route, and it announces a reallocated route of our own to the peer. The supervisor only redials once a session has actually closed, for example after the peer restarted. Only the dialing side redials, so give `--veilid-peer` to at least one side of each pair. Only DHT addresses survive a peer restart. A raw route blob peer is retried with the same blob, which fails once the route has changed.

Veilid starts after the other transports: attaching to the network and allocating a private route can take minutes on a cold start, so the ready file is written only once Veilid is up and has published its stable address (or 2 minutes after that, without it). Ctrl+C during startup shuts the half-started node down cleanly; any other Veilid startup failure stops the server. A binary built with `--all-targets` or by `cargo test --workspace` may be linked against veilid-core's in-process mock network (Cargo feature unification); the server detects this and refuses `--veilid`, so build release binaries with `cargo build -p subduction_cli`.

Veilid refuses to open its stores unless the data directory and everything in it is owned by the process's effective user **and group** (`path has incorrect owner/group`). On macOS/BSD a new directory inherits the group of its parent (e.g. `wheel` under `/tmp`), and on Linux the same happens under a setgid directory. So before starting Veilid the server creates `--veilid-data-dir` and changes it, and the files in it that the server's user owns, to the effective group. Symlinks are not followed. If that fails, the server stops with an error naming the directory. See [Data directory](../subduction_veilid/README.md#data-directory).

Veilid connections are anonymous at the transport layer. The Subduction handshake is the only peer authentication, exactly as with other transports. Veilid caps each message at 32 KiB, so larger sync messages are split into acknowledged fragments. Throughput is much lower than WebSocket or Iroh, and Veilid suits privacy-sensitive deployments better than bulk sync. See the [`subduction_veilid` README](../subduction_veilid/README.md) for the protocol details, [addresses](../subduction_veilid/README.md#addresses), and [route changes](../subduction_veilid/README.md#route-changes).

To build without Veilid (and without the `veilid-core` dependency):

```bash
cargo build -p subduction_cli --no-default-features --features native-tls,os-metrics
```

#### Metrics Options

| Flag | Default | Description |
|------|---------|-------------|
| `--metrics` | disabled | Enable the Prometheus metrics server |
| `--metrics-port <PORT>` | `9090` | Port for Prometheus metrics endpoint |
| `--metrics-refresh-interval <SECS>` | `60` | Interval for refreshing storage metrics |

#### Other Options

| Flag | Description |
|------|-------------|
| `--ready-file <PATH>` | Write a file on startup with the assigned port (`port`), peer ID (`peer_id`), iroh node ID (`iroh_node_id`, `iroh_addrs`), and the Veilid stable address (`veilid_address`) and current route blob (`veilid_route`) |

### `purge`

Delete all stored data.

```bash
subduction_cli purge --data-dir ./data
```

| Flag | Default | Description |
|------|---------|-------------|
| `-d, --data-dir <PATH>` | `./data` | Data directory to purge |
| `-y, --yes` | | Skip confirmation prompt |

## Examples

```bash
# Minimal server with an ephemeral key
subduction_cli server --ephemeral-key

# Server with persistent key and custom data directory
subduction_cli server --key-file ./key --data-dir /var/lib/subduction

# Two WebSocket servers syncing bidirectionally
subduction_cli server --key-file ./key1 --socket 0.0.0.0:8080 \
  --ws-peer ws://192.168.1.101:8080
subduction_cli server --key-file ./key2 --socket 0.0.0.0:8080 \
  --ws-peer ws://192.168.1.100:8080

# Iroh P2P (NAT-traversing, no WebSocket peers needed)
subduction_cli server --key-file ./key --iroh \
  --iroh-peer <remote-node-id>

# Iroh direct only (LAN, no relay)
subduction_cli server --key-file ./key --iroh --iroh-direct-only \
  --iroh-peer <node-id> --iroh-peer-addr 192.168.1.50:12345

# Veilid (anonymous private routes); read our stable address from the ready file
subduction_cli server --key-file ./key1 --veilid --ready-file ./ready1
grep veilid_address ./ready1   # veilid_address=VLD0:...

# Second node keeping a connection to the first over Veilid (redials
# automatically, also after node 1 restarts)
subduction_cli server --key-file ./key2 --data-dir ./data2 --veilid \
  --veilid-peer <veilid_address of node 1>

# Discovery mode (clients connect by service name instead of peer ID)
subduction_cli server --key-file ./key --service-name sync.example.com

# Enable Prometheus metrics
subduction_cli server --key-file ./key --metrics --metrics-port 9090

# Debug logging
RUST_LOG=debug subduction_cli server --ephemeral-key
```

<details>
<summary><h2>Running as a System Service</h2></summary>

The flake provides NixOS and Home Manager modules for running Subduction as a managed service.

### NixOS (systemd)

```nix
{
  inputs.subduction.url = "github:inkandswitch/subduction";

  outputs = { nixpkgs, subduction, ... }: {
    nixosConfigurations.myhost = nixpkgs.lib.nixosSystem {
      system = "x86_64-linux";
      modules = [
        subduction.nixosModules.default
        {
          services.subduction = {
            server = {
              enable = true;
              socket = "0.0.0.0:8080";
              dataDir = "/var/lib/subduction";
              keyFile = "/var/lib/subduction/key";
              timeout = 5;

              # WebSocket peers for bidirectional sync
              wsPeers = [
                "ws://192.168.1.100:8080"
                "ws://192.168.1.101:8080"
              ];

              # Iroh P2P transport
              iroh = {
                enable = true;
                peers = ["<remote-node-id>"];
                # directOnly = true;      # LAN only, no relay
                # relayUrl = "https://..."; # self-hosted relay
              };

              # Veilid transport (anonymous private routes)
              veilid = {
                enable = true;
                peers = ["VLD0:..."]; # stable addresses (veilid_address) of peers
                # dataDir = "/var/lib/subduction/veilid"; # default
                # namespace = "subduction";
              };

              # Prometheus metrics
              enableMetrics = true;
              metricsPort = 9090;
            };

            # Shared settings
            user = "subduction";
            group = "subduction";
            openFirewall = true;
          };
        }
      ];
    };
  };
}
```

This creates a systemd service: `subduction.service`

```bash
systemctl status subduction
journalctl -u subduction -f
```

### Home Manager (user service)

Works on both Linux (systemd user service) and macOS (launchd agent):

```nix
{
  inputs.subduction.url = "github:inkandswitch/subduction";

  outputs = { home-manager, subduction, ... }: {
    homeConfigurations.myuser = home-manager.lib.homeManagerConfiguration {
      modules = [
        subduction.homeManagerModules.default
        {
          services.subduction = {
            server = {
              enable = true;
              socket = "127.0.0.1:8080";
              keyFile = "/home/myuser/.config/subduction/key";
              # dataDir defaults to ~/.local/share/subduction

              wsPeers = ["ws://sync.example.com:8080"];

              iroh.enable = true;
            };
          };
        }
      ];
    };
  };
}
```

On Linux:
```bash
systemctl --user status subduction
```

On macOS:
```bash
launchctl list | grep subduction
tail -f ~/.cache/subduction/server.log
```

### Behind a Reverse Proxy (Caddy)

When running behind Caddy or another reverse proxy, bind to localhost, and give subduction a `serviceName`.

```nix
services.subduction.server = {
  enable = true;
  socket = "127.0.0.1:8080";
  serviceName = "sync.example.com";
  keyFile = "/var/lib/subduction/key";
};

services.caddy = {
  enable = true;
  virtualHosts."sync.example.com".extraConfig = ''
    reverse_proxy localhost:8080
  '';
};
```

Caddy automatically handles WebSocket upgrades and TLS certificates.

</details>

## Monitoring

### Prometheus

Enable the metrics endpoint:

```bash
subduction_cli server --key-file ./key --metrics --metrics-port 9090
```

Configure Prometheus to scrape:

```yaml
# prometheus.yml
scrape_configs:
  - job_name: 'subduction'
    static_configs:
      - targets: ['localhost:9090']
```

### Development Monitoring Stack

With Nix, use the built-in command to launch Loki, Prometheus, and Grafana with pre-configured datasources and dashboards:

```bash
nix develop
monitoring:start
```

This starts:
- **Loki** at `http://localhost:3100` (log aggregation)
- **Prometheus** at `http://localhost:9092` (metrics)
- **Grafana** at `http://localhost:3939` with pre-configured datasources and dashboards

The **Subduction** dashboard is auto-provisioned — open it directly at
<http://localhost:3939/d/subduction-main/subduction> (anonymous admin; no login).
`monitoring:start` waits for each service to bind its port and fails loudly if a
binary is missing (e.g. its Nix store path was garbage-collected — re-enter the
dev shell to re-realize it). Grafana is pinned to 12.x and kept as a dev-shell
dependency so its store path is retained and cannot be collected out from under
the command.

Run a metrics-enabled server so Prometheus has something to scrape:

```bash
cargo run -p subduction_cli -- server --ephemeral-key --auth open \
  --metrics --metrics-port 9090 --log-format json
```

To populate the dashboard's **log panels**, ship logs to Loki with `LOKI_URL`
and emit JSON (the panels use `{service="subduction"} | json`):

```bash
LOKI_URL=http://localhost:3100 \
  cargo run -p subduction_cli -- server --log-format json --ephemeral-key --auth open
```

> On the production server (bedrock), Grafana Alloy ships the systemd journal to
> Loki with `service="subduction"` automatically; just set `logFormat = "json"`
> in the NixOS module (the default) so the log panels can parse fields.

Then query logs in Grafana via the Explore tab with the Loki datasource:

```
{service="subduction"} |= ""
```

### Grafana Dashboard

Import the dashboard from `subduction_cli/monitoring/grafana/provisioning/dashboards/subduction.json`. It includes panels for connections, messages, sync operations, and storage.

## Environment Variables

| Variable | Description |
|----------|-------------|
| `RUST_LOG` | Log level filter for console output (e.g. `debug`, `info`, `subduction_core=trace`) |
| `LOKI_URL` | Grafana Loki endpoint for log shipping (e.g. `http://localhost:3100`) |
| `LOKI_LOG` | Log level filter for Loki (default: `info`). Same syntax as `RUST_LOG`. |
| `LOKI_SERVICE_NAME` | Service label for Loki (default: `subduction`) |
| `TOKIO_CONSOLE` | Set to any value to enable [tokio-console](https://github.com/tokio-rs/console) |
