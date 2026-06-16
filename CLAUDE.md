# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A SOCKS5 proxy that tunnels TCP over the [Reticulum Network Stack](https://reticulum.network/). Two roles in one binary: a **client** runs a local SOCKS5 server and multiplexes every connection over a single encrypted RNS link; a **server** (exit node) accepts that link and opens real TCP connections to targets. The wire protocol is byte-compatible with the reference [Python implementation](https://github.com/rsgrinko/reticulum-socks5-proxy), with two backward-compatible extensions (`EOF`, `KEEPALIVE`).

## Commands

```bash
cargo build --release
cargo test                              # all unit tests (most live in src/frame.rs)
cargo test --test <name>                # a single integration test, if added under tests/
cargo test frame::tests::encode_decode_round_trip   # a single unit test by path
cargo clippy --all-targets
cargo run -- server                     # or: cargo run --example server
cargo run -- client -d <hash>           # or: cargo run --example client -- -d <hash>
nix build        # builds the release binary via flake.nix
nix develop      # dev shell with the toolchain
```

The `examples/client.rs` and `examples/server.rs` are thin wrappers that call the same `run_client` / `run_server` entry points with a pre-filled subcommand — they exist so you can run one role without typing the subcommand, not as separate logic.

### Running anything end-to-end needs a Reticulum daemon

`rnsd` must be running (`pip install rns`, then `rnsd`, or `./examples/run_rnsd.sh` which points at `examples/rnsd_config/`). The node connects to it in **shared-client mode** (`RnsNode::connect_shared`) — it does not carry its own interfaces. Without a reachable `rnsd` the client hangs on path discovery and the server never announces.

## Architecture

The data path is: `App → SOCKS5 (client) → mux → RNS link → mux → TCP (server) → target`. Everything below is the machinery that makes a single link carry many sessions reliably.

- **`frame.rs`** — the wire format: `[1 byte type][4 byte session_id][2 byte payload_len][payload]`. `Frame::decode` returns `None` for *both* "incomplete, wait for more bytes" and "unknown type" — callers distinguish them by re-checking `FrameType::from_u8` on the leading byte. This distinction is load-bearing for desync detection (below). This file holds the bulk of the test suite.

- **`mux.rs`** — `MuxHandle`: the multiplexer over one link. Maps `session_id → mpsc::Sender`. Two subtleties that are easy to break:
  - **Chunking + send ordering.** Frames larger than `LINK_MDU` are split across multiple `send_on_link` calls. `send_frame` holds a `send_lock` across the whole chunk loop so two concurrent sessions can't interleave chunks and corrupt the receiver's single reassembly buffer.
  - **Desync = teardown.** `receive_data` reassembles chunks. This wire format has no frame delimiter, so if a chunk is lost the buffer can never re-align. When the leading byte of the remaining buffer isn't a valid frame type, the mux clears the buffer and tears down the link — reconnection restores framing. Do not try to "skip ahead" to resync; there is no safe resync point.
  - Deliberately avoids the RNS Channel API (its ACK path is unwired in rns-rs and fails after ~2 messages); uses raw `send_on_link` with `CONTEXT_NONE`.

- **`relay.rs`** — `relay_bidirectional`, shared by both roles. Two independent tokio tasks, one per direction, to honor **TCP half-close**. Read-side EOF sends an `Eof` frame (not `Close`); the peer shuts down only its write side and the reverse direction keeps flowing. The session tears down only when *both* directions finish. Three coordinating signals:
  - `shutdown` (`Notify`) — fired on *hard* failure only (I/O error, remote `Close`, link reset) to unblock the peer task immediately.
  - `local_eof` / `remote_eof` (`Notify`) — graceful half-close signals; the surviving direction arms a `HALF_CLOSE_TIMEOUT_SECS` inactivity timer (resets per byte) so a silent half-open peer can't pin the session forever.
  - Only the side that did *not* receive a remote `Close` sends a final `Close`, to avoid a redundant close landing in a reused session id.

- **`node.rs`** — `create_node()` factory + the `Callbacks` impl that funnels all RNS events (`LinkEstablished`, `LinkClosed`, `LinkData`, `PathUpdated`) into one `mpsc` channel as `ProxyEvent`. Both roles drive themselves off this single event stream.

- **`server.rs`** — per-link `MuxHandle` in a `HashMap<LinkId, MuxHandle>`. On `LinkClosed` it `reset()`s the mux so orphaned relay tasks (which now wait for *both* directions) see their `session_rx` close and release their target sockets — otherwise they leak. Persistent identity at `~/.reticulum/rns_proxy_identity` keeps the destination hash stable across restarts; periodic announce every 60s.

- **`client.rs`** — SOCKS5 handled by `fast-socks5` (TCP CONNECT only). `dispatch_and_reconnect` is the reconnection brain: on link loss it `reset()`s the mux and retries with exponential backoff (cap 30s), **re-recalling the server's signing pubkey each attempt** because a restarted server re-announces with a possibly-new identity. The accept loop rejects new SOCKS5 connections while `mux.is_connected()` is false.

- **`lib.rs`** — shared constants and path helpers (`ensure_path`, `recall_sig_pub`). Read the doc comments on `KEEPALIVE_INTERVAL_SECS` (3s) and `HALF_CLOSE_TIMEOUT_SECS` (120s) before changing them; both encode non-obvious timing constraints against rns-net's link staleness behavior.

### Keepalive — why it exists

Both ends send a payload-less `Keepalive` frame every `KEEPALIVE_INTERVAL_SECS` (3s). rns-net's built-in link keepalive can starve: when one side sends, the peer's receipt refreshes its inbound timer and suppresses *its* keepalive, so the first side gets no inbound traffic and goes stale while idle. The app-level frame forces inbound traffic both ways. Receivers discard it — its arrival has already refreshed the timer.

The stale window is **RTT-dependent**, not a fixed 10s. In rns-core it is `clamp(rtt * 205.7, 5, 360) * 2` seconds: a **10s floor** (`LINK_KEEPALIVE_MIN` 5s × `LINK_STALE_FACTOR` 2, reached only for sub-~24ms RTT) that grows with RTT (~41s at 100ms, ~205s at 500ms). The 3s interval is sized against that worst-case 10s floor — ~3.3× headroom, survives one dropped keepalive (6s < 10s) — so it's safe at every RTT. Don't raise it near 10s.

`HALF_CLOSE_TIMEOUT_SECS` (120s) is a separate concern: it's not derived from staleness. Because the keepalive keeps the link permanently `Active`, link death will *never* reap a half-open session whose peer went silent, so the app needs its own idle reaper. It resets per byte transferred, so it can't interrupt an active-but-slow transfer — it only bounds genuine idle. The value is a generous policy choice, not a constraint from rns-net.

### Protocol compatibility constraint

`EOF` (`0x06`) and `KEEPALIVE` (`0x07`) are Rust-only extensions. They stay wire-compatible with the Python base protocol *only because* every frame is length-prefixed and `0x07` is the highest valid type. If you add a frame type, keep it contiguous and update `FrameType::from_u8` — a gap or an out-of-range byte will be read as a desync and tear the link down. The Rust receiver is intentionally strict here (unknown leading byte ⇒ desync), so it interoperates with the base protocol + these two extensions but nothing outside the table.

## Dependencies

`rns-net`, `rns-core`, `rns-crypto` are published crates from crates.io (not vendored). The proxy talks to Reticulum entirely through `rns-net`'s `RnsNode` / `Callbacks` API.
