//! Frame protocol — wire-compatible with the Python implementation.
//!
//! All TCP sessions are multiplexed over a single RNS link. Each session gets
//! a unique `session_id`. Data is exchanged as frames:
//!
//! ```text
//! [1 byte type][4 bytes session_id][2 bytes payload length][payload]
//! ```

use std::fmt;

// ---------------------------------------------------------------------------
// Frame types and constants
// ---------------------------------------------------------------------------

/// Frame header size: 1 (type) + 4 (session_id) + 2 (payload length) = 7
pub const HDR_SIZE: usize = 7;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FrameType {
    /// Client requests to open a connection to host:port
    Connect = 0x01,
    /// Server confirms the connection succeeded
    ConnectOk = 0x02,
    /// Server reports a connection error (payload = UTF-8 reason)
    ConnectErr = 0x03,
    /// Bidirectional data transfer
    Data = 0x04,
    /// Either side closes the session
    Close = 0x05,
    /// Half-close: the sender has finished writing (its read side hit EOF).
    /// The receiver should shut down its TCP write side but keep relaying the
    /// reverse direction until it, too, finishes.
    Eof = 0x06,
    /// Application-level keepalive (no payload, session id ignored). Carries no
    /// data; its only purpose is to refresh the peer's link inbound timer so an
    /// idle link doesn't go stale. Receivers ignore it.
    Keepalive = 0x07,
}

impl FrameType {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0x01 => Some(Self::Connect),
            0x02 => Some(Self::ConnectOk),
            0x03 => Some(Self::ConnectErr),
            0x04 => Some(Self::Data),
            0x05 => Some(Self::Close),
            0x06 => Some(Self::Eof),
            0x07 => Some(Self::Keepalive),
            _ => None,
        }
    }
}

impl fmt::Display for FrameType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Connect => write!(f, "CONNECT"),
            Self::ConnectOk => write!(f, "CONN_OK"),
            Self::ConnectErr => write!(f, "CONN_ERR"),
            Self::Data => write!(f, "DATA"),
            Self::Close => write!(f, "CLOSE"),
            Self::Eof => write!(f, "EOF"),
            Self::Keepalive => write!(f, "KEEPALIVE"),
        }
    }
}

// ---------------------------------------------------------------------------
// Frame encode / decode
// ---------------------------------------------------------------------------

/// A multiplexed frame on the wire.
#[derive(Debug, Clone)]
pub struct Frame {
    pub frame_type: FrameType,
    pub session_id: u32,
    pub payload: Vec<u8>,
}

impl Frame {
    pub fn new(frame_type: FrameType, session_id: u32, payload: Vec<u8>) -> Self {
        Self {
            frame_type,
            session_id,
            payload,
        }
    }

    /// Encode a frame into bytes (wire format).
    pub fn encode(&self) -> Vec<u8> {
        assert!(
            self.payload.len() <= u16::MAX as usize,
            "frame payload exceeds 65535 bytes"
        );
        let len = self.payload.len() as u16;
        let mut buf = Vec::with_capacity(HDR_SIZE + self.payload.len());
        buf.push(self.frame_type as u8);
        buf.extend_from_slice(&self.session_id.to_be_bytes());
        buf.extend_from_slice(&len.to_be_bytes());
        buf.extend_from_slice(&self.payload);
        buf
    }

    /// Decode a frame from a complete buffer (header + payload).
    /// Returns `None` if the buffer is too small or the type is unknown.
    pub fn decode(buf: &[u8]) -> Option<(Self, usize)> {
        if buf.len() < HDR_SIZE {
            return None;
        }
        let frame_type = FrameType::from_u8(buf[0])?;
        let session_id = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]);
        let payload_len = u16::from_be_bytes([buf[5], buf[6]]) as usize;
        let total = HDR_SIZE + payload_len;
        if buf.len() < total {
            return None;
        }
        let payload = buf[HDR_SIZE..total].to_vec();
        Some((
            Self {
                frame_type,
                session_id,
                payload,
            },
            total,
        ))
    }
}

// ---------------------------------------------------------------------------
// CONNECT payload helpers
// ---------------------------------------------------------------------------

/// Build a CONNECT frame payload: `[1 byte host_len][host bytes][2 bytes port BE]`
///
/// Returns `None` if the host exceeds 255 bytes (the length field is one byte).
pub fn encode_connect_payload(host: &str, port: u16) -> Option<Vec<u8>> {
    let h = host.as_bytes();
    if h.len() > 255 {
        return None;
    }
    let mut buf = Vec::with_capacity(1 + h.len() + 2);
    buf.push(h.len() as u8);
    buf.extend_from_slice(h);
    buf.extend_from_slice(&port.to_be_bytes());
    Some(buf)
}

/// Parse a CONNECT frame payload. Returns `(host, port)`.
pub fn decode_connect_payload(data: &[u8]) -> Option<(String, u16)> {
    if data.is_empty() {
        return None;
    }
    let n = data[0] as usize;
    if data.len() < 1 + n + 2 {
        return None;
    }
    let host = String::from_utf8(data[1..1 + n].to_vec()).ok()?;
    let port = u16::from_be_bytes([data[1 + n], data[2 + n]]);
    Some((host, port))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_decode_round_trip() {
        let frame = Frame::new(FrameType::Data, 0xDEADBEEF, b"hello world".to_vec());
        let bytes = frame.encode();
        let (decoded, consumed) = Frame::decode(&bytes).expect("decodes");
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded.frame_type, FrameType::Data);
        assert_eq!(decoded.session_id, 0xDEADBEEF);
        assert_eq!(decoded.payload, b"hello world");
    }

    #[test]
    fn decode_empty_payload_frame() {
        let bytes = Frame::new(FrameType::Eof, 7, Vec::new()).encode();
        assert_eq!(bytes.len(), HDR_SIZE);
        let (decoded, consumed) = Frame::decode(&bytes).expect("decodes");
        assert_eq!(consumed, HDR_SIZE);
        assert_eq!(decoded.frame_type, FrameType::Eof);
        assert!(decoded.payload.is_empty());
    }

    #[test]
    fn decode_incomplete_header_waits() {
        // Fewer than HDR_SIZE bytes: not enough to decode, but a valid head byte.
        let buf = [FrameType::Data as u8, 0, 0];
        assert!(Frame::decode(&buf).is_none());
        assert!(FrameType::from_u8(buf[0]).is_some());
    }

    #[test]
    fn decode_incomplete_payload_waits() {
        // Header declares an 8-byte payload but only 2 bytes are present.
        let mut buf = Frame::new(FrameType::Data, 1, vec![0u8; 8]).encode();
        buf.truncate(HDR_SIZE + 2);
        assert!(Frame::decode(&buf).is_none());
    }

    #[test]
    fn decode_invalid_type_is_desync_not_wait() {
        // A full-size buffer whose leading byte is not a valid frame type. This
        // is the signal `receive_data` uses to detect an unrecoverable desync.
        let buf = [0xFF, 0, 0, 0, 1, 0, 0, 0xAA, 0xBB];
        assert!(Frame::decode(&buf).is_none());
        assert!(FrameType::from_u8(buf[0]).is_none());
    }

    #[test]
    fn decode_reports_consumed_for_trailing_bytes() {
        // Two frames concatenated: decode the first, report only its length.
        let mut buf = Frame::new(FrameType::Data, 1, b"ab".to_vec()).encode();
        let first_len = buf.len();
        buf.extend(Frame::new(FrameType::Close, 2, Vec::new()).encode());
        let (decoded, consumed) = Frame::decode(&buf).expect("decodes first");
        assert_eq!(consumed, first_len);
        assert_eq!(decoded.session_id, 1);
        assert_eq!(decoded.payload, b"ab");
    }

    #[test]
    fn all_frame_types_round_trip_through_u8() {
        for ft in [
            FrameType::Connect,
            FrameType::ConnectOk,
            FrameType::ConnectErr,
            FrameType::Data,
            FrameType::Close,
            FrameType::Eof,
            FrameType::Keepalive,
        ] {
            assert_eq!(FrameType::from_u8(ft as u8), Some(ft));
        }
        // 0x07 (Keepalive) is the highest valid type; 0x08 must be rejected so
        // the receiver's desync detection still works.
        assert_eq!(FrameType::from_u8(0x08), None);
    }

    #[test]
    fn connect_payload_round_trip() {
        let payload = encode_connect_payload("example.com", 443).expect("fits in 255 bytes");
        let (host, port) = decode_connect_payload(&payload).expect("parses");
        assert_eq!(host, "example.com");
        assert_eq!(port, 443);
    }

    #[test]
    fn connect_payload_rejects_truncated() {
        let payload = encode_connect_payload("example.com", 443).expect("fits in 255 bytes");
        assert!(decode_connect_payload(&payload[..payload.len() - 1]).is_none());
        assert!(decode_connect_payload(&[]).is_none());
    }

    #[test]
    fn connect_payload_rejects_host_too_long() {
        let long_host = "a".repeat(256);
        assert!(encode_connect_payload(&long_host, 80).is_none());
    }
}
