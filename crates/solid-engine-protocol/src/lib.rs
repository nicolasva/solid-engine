//! SolidEngine binary protocol v1.
//!
//! Envelope (little-endian):
//! `MAGIC u32 | VERSION u8 | TYPE u8 | FLAGS u16 | REQUEST_ID u64 | BODY_LEN u32 | BODY | CRC32 u32`
//! The CRC32 covers the header and the body. Responses reuse the request's `REQUEST_ID`
//! and have type `TYPE_REQUETE | 0x80` (or `0xFF` for an error).

pub mod client;
mod codec;
mod message;

pub use codec::{
    append_frame, read_frame, write_frame, write_pending_and_frame, Frame, ProtocolError,
    HEADER_LEN, MAGIC, VERSION,
};
pub use message::{cap, Capabilities, CapabilityEntry, DispatchBody, Request, Response};

pub mod msg {
    pub const PING: u8 = 1;
    pub const PUSH_JOB: u8 = 2;
    pub const CLAIM_NEXT_JOB: u8 = 3;
    pub const ACK_JOB: u8 = 4;
    pub const NACK_JOB: u8 = 5;
    pub const EXTEND_LEASE: u8 = 6;
    pub const GET_JOB: u8 = 7;
    pub const CANCEL_JOB: u8 = 8;
    pub const WAIT_FOR_JOB: u8 = 9;
    pub const GET_QUEUE_STATS: u8 = 10;
    pub const AUTH: u8 = 11;
    pub const CLAIM_BATCH: u8 = 12;
    pub const ACK_BATCH: u8 = 13;
    pub const SUBSCRIBE: u8 = 14;
    pub const CREDIT: u8 = 15;
    /// Frame pushed by the server: jobs assigned to a subscription (`request_id` = that of the Subscribe).
    pub const DISPATCH: u8 = 16;
    /// Publishes several jobs in one request; one result per job in the response.
    pub const PUSH_BATCH: u8 = 17;
    /// C2.4-b: pure read of the capabilities announced by the server for this connection (empty request body).
    pub const GET_CAPABILITIES: u8 = 18;
    /// C2.4-c3-e (additive, v1 frame unchanged): read-only resolution of a name, never creates a mapping.
    pub const RESOLVE_CHANNEL: u8 = 19;
    /// Explicit (idempotent) creation of a name; the only request that can publish an Exact identity.
    pub const CREATE_CHANNEL: u8 = 20;
    /// Exact variants: the body carries a `ChannelRef` (wire u32, Exact only) in place of the u16 `channel_id`.
    pub const PUSH_JOB_EXACT: u8 = 21;
    pub const PUSH_BATCH_EXACT: u8 = 22;
    pub const CLAIM_NEXT_JOB_EXACT: u8 = 23;
    pub const CLAIM_BATCH_EXACT: u8 = 24;
    pub const GET_JOB_EXACT: u8 = 25;
    pub const CANCEL_JOB_EXACT: u8 = 26;
    pub const GET_QUEUE_STATS_EXACT: u8 = 27;
    /// Binding of the connection to the expected instance (c3-g, R12-1). Mandatory before any Exact frame.
    pub const BIND_EXACT_INSTANCE: u8 = 28;
    pub const SUBSCRIBE_EXACT: u8 = 29;
    pub const RESPONSE_BIT: u8 = 0x80;
    pub const ERROR: u8 = 0xFF;
}
