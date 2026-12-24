# Metroserver

A Rust WebSocket server for Metrolist's "Listen Together" feature. Clients exchange
protobuf messages with gzip compression. The client lives in the
[Metrolist](https://github.com/MetrolistGroup/Metrolist) repository, and
[docs/metrolist-integration.md](docs/metrolist-integration.md) describes how the
two work together.

## Quickstart

Install Rust through `rustup` and the protobuf compiler, `protoc`. The repository
pins Rust 1.100.1 in `rust-toolchain.toml`. On Debian or Ubuntu, install `protoc`
with `sudo apt-get install protobuf-compiler`.

Cargo generates protobuf bindings from the `metroproto` submodule during the build.

```bash
git clone --recurse-submodules https://github.com/MetrolistGroup/metroserver
cd metroserver

# Build the server
cargo build --release --locked

# Run on default port 8080
./target/release/metroserver

# Run on custom port
PORT=9000 ./target/release/metroserver

# Run with a User-Agent policy and the protected User-Agent report
cp ua_policy.example.json ua_policy.json
UA_POLICY_FILE=./ua_policy.json UA_ADMIN_TOKEN='replace-me' ./target/release/metroserver

# Read persistent connection counts
curl -H 'Authorization: Bearer replace-me' http://localhost:8080/uas
```

## Configuration

`PORT` sets the HTTP/WebSocket port. It defaults to `8080`. The server exits at
startup if the value is not a valid port.

`TRUSTED_PROXY_CIDRS` is a comma-separated list of proxy address ranges allowed
to supply `CF-Connecting-IP` for connection and room-creation limits. It defaults
to loopback addresses for a local Cloudflare Tunnel. Set the connector's address
range when it runs in another container or host. An explicitly empty value
disables forwarded addresses. Other peers use their socket address, and invalid
forwarded addresses are ignored. Only trust proxies that replace this header.

Native clients can connect without an `Origin` header. Requests with an `Origin`
must match the server host.

`UA_POLICY_FILE` points at a JSON User-Agent policy. Every client gets normal
service unless a rule names it: `block` refuses the connection, `advert` replaces
the queue title with an ad, and `rickroll` does that and slips Never Gonna Give
You Up into the queue. Only normal-service clients can host. The `allow` list is
accepted for older policy files and has no effect. A rule matches when the
User-Agent contains it, in any letter case. When several rules match, `block` wins
over `rickroll`, and `rickroll` wins over `advert`. Send `SIGHUP` to reload the
policy for new connections. See `ua_policy.example.json`.

`DATABASE_FILE` sets the redb database path and defaults to `metroserver.db`.
The Docker image sets it to `/app/data/metroserver.db`. The database has `0600`
permissions because it holds reconnect tokens.

The server saves changed rooms and connection counts every two seconds and once
more during a graceful shutdown. A crash can lose changes since the last
successful save. Counts cover up to 10,000 distinct, sanitized User-Agent values.

If the file is not a redb database, such as one from the old Go server, the server
exits with an error and leaves the file unchanged. Move it away or choose another
`DATABASE_FILE` to start with an empty database.

`RUST_LOG` sets the log level and defaults to `info`. Logs are JSON lines on
standard output.

`UA_ADMIN_TOKEN` enables `/uas`. Send it as a bearer token to read the connection
counts. Without the token, `/uas` is not exposed.

## Protocol features

Clients list optional features in `client_capabilities.features`; the server
answers with the subset it enabled. Older clients that send none keep the
original behaviour.

| Feature | Effect |
|---|---|
| `request_id` | Envelope `request_id` is echoed on replies and errors; silent commands get an `ack`; throttled `request_sync` returns `sync_rate_limited`. |
| `origin_tag` | `sync_playback.origin_user_id` names the user whose action caused it. |
| `drift_report` | Positions reported in `ping` come back as `pong.drift_ms`. |
| `desync_canary` | A `ping.state_hash` mismatch sets `pong.state_mismatch` and triggers a `sync_state`. |
| `server_restarting` | `server_restarting` arrives before a graceful shutdown with close code 1012. |
| `suggestion_ack` | Guests receive `suggestion_submitted` with their suggestion ID. |
| `replace_queue` | `change_track` with `replace_queue` replaces the queue even when empty. |
| `host_sequence` | Play/pause/seek with an older `host_sequence` are rejected as `stale_action`. |
| `track_revision` | `buffer_ready.track_revision` must match the latest `change_track`. |
| `update_track` | `update_track` corrects current-track metadata without restarting it. |

Metrolist requests every feature except `update_track`.

A host that stays disconnected for 30 seconds is replaced by the connected
listener with the lowest round trip; the original host takes the room back if
they reconnect within the 15-minute grace period.

## Project structure

- `src/main.rs` starts the server and handles shutdown and policy reloads.
- `src/http.rs` serves `/ws`, `/health` and `/uas`, and enforces connection limits.
- `src/websocket.rs` runs one connection, and `src/client.rs` holds its send queue.
- `src/wire.rs` encodes and decodes envelopes, and `src/validation.rs` cleans input.
- `src/server.rs` routes messages and keeps the registry of rooms and tokens.
- `src/rooms.rs` handles joining, leaving, moderation, host transfers and suggestions.
- `src/playback.rs` handles playback actions, and `src/state.rs` defines room state.
- `src/lifecycle.rs` handles reconnects, host failover and session expiry.
- `src/persistence.rs` converts rooms to saved records, and `src/store.rs` writes them.
- `src/policy.rs` applies the User-Agent policy.
- `src/config.rs` holds the limits, protocol names and environment settings.
- `tests/` contains integration, protocol and persistence tests.
- `build.rs` generates the protobuf bindings with `prost-build` and `protoc`.
- `metroproto/` is the protobuf schema submodule, which Metrolist also uses.

## Development

CI runs these checks on every pull request:

```bash
cargo fmt --all -- --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
```

## Docker

The Docker build compiles a release binary with musl and runs it as the
`metrolist` user, UID and GID 1000. Mount `/app/data` to keep the database across
container replacements. The image has a health check that requests `/health`.

```bash
# Clone the repository
git clone --recurse-submodules https://github.com/MetrolistGroup/metroserver
cd metroserver

# Build locally
docker build -t metroserver:latest .

# Run on port 8080
docker run -d \
  -p 8080:8080 \
  -e PORT=8080 \
  -v metroserver-data:/app/data \
  --name metroserver \
  metroserver:latest

# Run on custom port with a User-Agent policy
docker run -d \
  -p 9000:9000 \
  -e PORT=9000 \
  -e UA_POLICY_FILE=/config/ua_policy.json \
  -e UA_ADMIN_TOKEN="$UA_ADMIN_TOKEN" \
  -v "$PWD/ua_policy.example.json:/config/ua_policy.json:ro" \
  -v metroserver-data:/app/data \
  --name metroserver \
  metroserver:latest
```

## Docker Compose

Set `UA_ADMIN_TOKEN` in your shell or Compose `.env` file before starting the
service if you want to enable `/uas`.

```yaml
---
services:
  metroserver:
    image: ghcr.io/metrolistgroup/metroserver:latest
    ports:
      - "8080:8080"
    environment:
      - PORT=8080
      - UA_POLICY_FILE=/config/ua_policy.json
      - UA_ADMIN_TOKEN=${UA_ADMIN_TOKEN:-}
    volumes:
      - ./ua_policy.example.json:/config/ua_policy.json:ro
      - user-agent-data:/app/data
    restart: unless-stopped
    # Graceful shutdown drains clients and saves state within 10 seconds.
    stop_grace_period: 15s

volumes:
  user-agent-data:
```
