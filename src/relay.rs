//! Bidirectional TCP ↔ RNS relay — used by both client and server sessions.

use std::sync::Arc;
use std::time::Duration;

use log::{debug, warn};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{mpsc, Notify};

use crate::frame::{Frame, FrameType};
use crate::mux::MuxHandle;
use crate::HALF_CLOSE_TIMEOUT_SECS;

/// Relay data bidirectionally between a TCP stream and an RNS mux session.
///
/// Each direction runs independently so the session honours TCP half-close:
/// when one side finishes writing (its read side hits EOF) we send an `Eof`
/// frame, and the peer shuts down its TCP write side while the reverse
/// direction keeps flowing. The session is only torn down once both directions
/// have finished, or when a hard failure (I/O error, remote `Close`, or link
/// reset) fires the shared `shutdown` signal to stop the peer direction
/// promptly.
pub async fn relay_bidirectional(
    sid: u32,
    stream: tokio::net::TcpStream,
    mux: MuxHandle,
    mut session_rx: mpsc::UnboundedReceiver<Frame>,
) {
    let (mut tcp_read, mut tcp_write) = stream.into_split();

    // Fired only on a hard teardown (I/O error, remote CLOSE, or link reset) to
    // unblock the peer direction, which may be parked on I/O. A graceful EOF
    // does NOT fire this — it half-closes one direction and leaves the other
    // running. `notify_one` stores a permit if the peer isn't parked yet, so the
    // signal can't be lost to a wakeup race.
    let shutdown = Arc::new(Notify::new());

    // Graceful half-close signals: each direction fires its own notify when it
    // finishes via EOF, telling the *surviving* direction to arm an inactivity
    // timeout so a now-silent peer can't pin a half-open session open forever.
    let local_eof = Arc::new(Notify::new()); // tcp->rns hit local read EOF
    let remote_eof = Arc::new(Notify::new()); // rns->tcp got a remote EOF frame
    let half_close_timeout = Duration::from_secs(HALF_CLOSE_TIMEOUT_SECS);

    // TCP -> RNS
    let mux_fwd = mux.clone();
    let shutdown_t2r = Arc::clone(&shutdown);
    let local_eof_t = Arc::clone(&local_eof);
    let remote_eof_t = Arc::clone(&remote_eof);
    let tcp_to_rns = tokio::spawn(async move {
        let mut buf = [0u8; 4096];
        // Set once the reverse direction half-closes: we're now the only live
        // direction, so bound our idle time. The `sleep` arm is recreated each
        // iteration, so it resets on every read and only fires after a full
        // idle window with no traffic.
        let mut half_open = false;
        loop {
            tokio::select! {
                read = tcp_read.read(&mut buf) => match read {
                    // Local read side hit EOF: half-close so the peer shuts down
                    // its write side, but leave the reverse direction alive.
                    Ok(0) => {
                        mux_fwd.send(FrameType::Eof, sid, Vec::new());
                        local_eof_t.notify_one();
                        break;
                    }
                    Ok(n) => mux_fwd.send(FrameType::Data, sid, buf[..n].to_vec()),
                    Err(e) => {
                        debug!("[{}] TCP read error: {}", sid, e);
                        shutdown_t2r.notify_one();
                        break;
                    }
                },
                _ = remote_eof_t.notified() => half_open = true,
                _ = tokio::time::sleep(half_close_timeout), if half_open => {
                    debug!("[{}] half-open idle timeout (tcp->rns)", sid);
                    break;
                }
                _ = shutdown_t2r.notified() => break,
            }
        }
    });

    // RNS -> TCP
    // Returns true if the remote initiated the close (sent a Close frame), so
    // the final cleanup can skip echoing a redundant Close back.
    let shutdown_r2t = Arc::clone(&shutdown);
    let local_eof_r = Arc::clone(&local_eof);
    let remote_eof_r = Arc::clone(&remote_eof);
    let rns_to_tcp = tokio::spawn(async move {
        let mut remote_closed = false;
        let mut half_open = false;
        loop {
            tokio::select! {
                frame = session_rx.recv() => {
                    let frame = match frame {
                        Some(f) => f,
                        // The mux dropped our sender (link reset / cleanup):
                        // tear down the whole session, including the local read.
                        None => {
                            shutdown_r2t.notify_one();
                            break;
                        }
                    };
                    match frame.frame_type {
                        FrameType::Data => {
                            if let Err(e) = tcp_write.write_all(&frame.payload).await {
                                warn!("[{}] TCP write error: {}", sid, e);
                                shutdown_r2t.notify_one();
                                break;
                            }
                        }
                        // Remote finished writing: half-close our write side and
                        // stop, but let the reverse direction keep reading.
                        FrameType::Eof => {
                            let _ = tcp_write.shutdown().await;
                            remote_eof_r.notify_one();
                            break;
                        }
                        FrameType::Close => {
                            remote_closed = true;
                            shutdown_r2t.notify_one();
                            break;
                        }
                        _ => {}
                    }
                }
                _ = local_eof_r.notified() => half_open = true,
                _ = tokio::time::sleep(half_close_timeout), if half_open => {
                    debug!("[{}] half-open idle timeout (rns->tcp)", sid);
                    break;
                }
                _ = shutdown_r2t.notified() => break,
            }
        }
        remote_closed
    });

    // Wait for BOTH directions. A graceful half-close ends only one task; the
    // session stays open until the other direction also finishes — on its own
    // EOF/CLOSE, a hard teardown via `shutdown`, or the half-open idle timeout.
    let (_, r2t_result) = tokio::join!(tcp_to_rns, rns_to_tcp);

    // Only send Close if we are initiating — echoing it back when the remote
    // already sent Close is redundant and can land in a reused session.
    let remote_closed = r2t_result.unwrap_or(false);
    if !remote_closed {
        mux.send(FrameType::Close, sid, Vec::new());
    }
    mux.drop_session(sid);
}
