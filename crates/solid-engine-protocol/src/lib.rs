//! Protocole binaire SolidEngine v1.
//!
//! Enveloppe (little-endian) :
//! `MAGIC u32 | VERSION u8 | TYPE u8 | FLAGS u16 | REQUEST_ID u64 | BODY_LEN u32 | BODY | CRC32 u32`
//! Le CRC32 couvre l'en-tête et le corps. Les réponses reprennent le `REQUEST_ID` de la requête
//! et ont pour type `TYPE_REQUETE | 0x80` (ou `0xFF` pour une erreur).

pub mod client;
mod codec;
mod message;

pub use codec::{append_frame, read_frame, write_frame, write_pending_and_frame, Frame, ProtocolError, HEADER_LEN, MAGIC, VERSION};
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
    /// Trame poussée par le serveur : jobs attribués à un abonnement (`request_id` = celui du Subscribe).
    pub const DISPATCH: u8 = 16;
    /// Publie plusieurs jobs en une requête ; un résultat par job dans la réponse.
    pub const PUSH_BATCH: u8 = 17;
    /// C2.4-b : lecture pure des capacités annoncées par le serveur pour cette connexion (corps de requête vide).
    pub const GET_CAPABILITIES: u8 = 18;
    /// C2.4-c3-e (additif, trame v1 inchangée) : résolution d'un nom en lecture seule, ne crée jamais de mapping.
    pub const RESOLVE_CHANNEL: u8 = 19;
    /// Création explicite (idempotente) d'un nom ; seule requête qui peut publier une identité Exact.
    pub const CREATE_CHANNEL: u8 = 20;
    /// Variantes Exact : le corps porte une `ChannelRef` (u32 de fil, Exact uniquement) à la place du `channel_id` u16.
    pub const PUSH_JOB_EXACT: u8 = 21;
    pub const PUSH_BATCH_EXACT: u8 = 22;
    pub const CLAIM_NEXT_JOB_EXACT: u8 = 23;
    pub const CLAIM_BATCH_EXACT: u8 = 24;
    pub const GET_JOB_EXACT: u8 = 25;
    pub const CANCEL_JOB_EXACT: u8 = 26;
    pub const GET_QUEUE_STATS_EXACT: u8 = 27;
    /// Liaison de la connexion à l'instance attendue (c3-g, R12-1). Obligatoire avant toute trame Exact.
    pub const BIND_EXACT_INSTANCE: u8 = 28;
    pub const SUBSCRIBE_EXACT: u8 = 29;
    pub const RESPONSE_BIT: u8 = 0x80;
    pub const ERROR: u8 = 0xFF;
}
