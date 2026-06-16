//! RNS SOCKS5 proxy — shared types, protocol, and helpers.
//!
//! All TCP sessions are multiplexed over a single RNS link. Each session gets
//! a unique `session_id`. Data is exchanged as frames:
//!
//! ```text
//! [1 byte type][4 bytes session_id][2 bytes payload length][payload]
//! ```

pub mod cli;
pub mod client;
pub mod frame;
pub mod mux;
pub mod node;
pub mod relay;
pub mod server;

// Re-export commonly used items so existing `use crate::*` still works.
pub use frame::{decode_connect_payload, encode_connect_payload, Frame, FrameType};
pub use node::{create_node, ProxyEvent};
pub use relay::relay_bidirectional;

use log::info;
use rns_net::{DestHash, RnsNode};

// ---------------------------------------------------------------------------
// RNS application identity
// ---------------------------------------------------------------------------

pub const APP_NAME: &str = "rns_socks";
pub const APP_ASPECT: &str = "proxy";

/// Interval between application-level keepalive frames, in seconds.
///
/// `rns-net`'s built-in link keepalive can starve: when one side sends a
/// keepalive, the peer's receipt refreshes its inbound timer and suppresses its
/// own keepalive, so the first side never gets inbound traffic and the link goes
/// stale while idle. We send a tiny `Keepalive` frame from both ends
/// unconditionally to keep each peer's inbound timer fresh.
///
/// The stale window is RTT-dependent: in rns-core it is
/// `clamp(rtt * 205.7, 5, 360) * 2` seconds, so it starts at a **10s floor**
/// (5s `LINK_KEEPALIVE_MIN` x 2 `LINK_STALE_FACTOR`, hit for sub-~24ms RTT) and
/// grows with RTT (e.g. ~41s at 100ms, ~205s at 500ms). We size this interval
/// against the worst-case 10s floor, not a typical RTT: 3s leaves ~3.3x headroom
/// and survives a dropped keepalive (6s < 10s). At realistic RTTs the margin is
/// far larger.
pub const KEEPALIVE_INTERVAL_SECS: u64 = 3;

/// Idle timeout for a half-closed session, in seconds.
///
/// Once one relay direction finishes gracefully (it sent or received `EOF`),
/// the session is half-open and stays alive so the reverse direction can keep
/// flowing. But a peer that half-closes and then goes silent forever — never
/// sending data, `EOF`, or `CLOSE` — would otherwise pin the surviving relay
/// task and its target socket open indefinitely (the link keepalive means link
/// teardown won't reap it either). So the surviving direction bounds itself
/// with this *inactivity* timeout: it resets on every byte transferred, so an
/// active transfer is never interrupted, but a truly idle half-open session is
/// torn down. Generous enough to cover slow first-byte latency.
pub const HALF_CLOSE_TIMEOUT_SECS: u64 = 120;

// ---------------------------------------------------------------------------
// Shared path discovery helpers
// ---------------------------------------------------------------------------

/// Ensure a path to the destination exists, requesting one if needed.
///
/// Returns `true` if a path is available, `false` if the path was not found
/// after `timeout_secs` seconds of polling.
pub async fn ensure_path(node: &RnsNode, dest_hash: &[u8; 16], timeout_secs: u32) -> bool {
    let dh = DestHash(*dest_hash);

    if node.has_path(&dh).unwrap_or(false) {
        return true;
    }

    info!("Requesting path...");
    let _ = node.request_path(&dh);

    for _ in 0..timeout_secs {
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        if node.has_path(&dh).unwrap_or(false) {
            return true;
        }
    }

    false
}

/// Recall the signing public key for a destination.
///
/// Returns the 32-byte Ed25519 public key on success, or `None` if the
/// identity could not be recalled.
pub fn recall_sig_pub(node: &RnsNode, dest_hash: &[u8; 16]) -> Option<[u8; 32]> {
    let dh = DestHash(*dest_hash);
    match node.recall_identity(&dh) {
        Ok(Some(recalled)) => {
            let sig_pub: [u8; 32] = recalled.public_key[32..64].try_into().unwrap();
            Some(sig_pub)
        }
        _ => None,
    }
}
