use crate::codec::{Frame, ProtocolError, PutExt, Reader};
use crate::msg;
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::{
    ClaimedJob, EngineError, ErrorCode, JobState, JobView, JobViewRef, NackKind, PushOutcome,
    PushRequest, Reservation, Stats,
};

/// NACK `delay_ms`: sentinel value meaning "apply the backoff policy".
const DELAY_FROM_POLICY: u64 = u64::MAX;
const NACK_FAIL: u8 = 1;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Request {
    Ping,
    /// Authentication of a TCP connection (shared token).
    Auth(Vec<u8>),
    PushJob(PushRequest),
    ClaimNextJob {
        channel_id: u16,
        lease_ms: u32,
        wait_ms: u32,
    },
    AckJob(Reservation),
    NackJob {
        reservation: Reservation,
        kind: NackKind,
    },
    ExtendLease {
        reservation: Reservation,
        lease_ms: u32,
    },
    GetJob {
        job_id: u128,
    },
    CancelJob {
        job_id: u128,
    },
    WaitForJob {
        channel_id: u16,
        timeout_ms: u32,
    },
    GetQueueStats {
        channel_id: Option<u16>,
    },
    /// Reserves up to `max` jobs at once; waits at most `wait_ms`, for the first one only.
    ClaimBatch {
        channel_id: u16,
        lease_ms: u32,
        max: u32,
        wait_ms: u32,
    },
    /// Acknowledges several reservations; each is verified (fencing) and reported separately.
    AckBatch(Vec<Reservation>),
    /// Publishes several jobs at once; each is validated and reported separately (partial success possible).
    PushBatch(Vec<PushRequest>),
    /// Hyperlane: the server pushes the queue's jobs on this connection, within the credit limit.
    /// A single subscription per connection; unacknowledged jobs expire like normal claims.
    Subscribe {
        channel_id: u16,
        lease_ms: u32,
        credits: u32,
    },
    /// Adds credits to the subscription. No response: the server never responds to a Credit.
    Credit {
        credits: u32,
    },
    /// Binds the connection to the instance whose token (`Capabilities::instance`) is expected. No business mutation.
    BindExactInstance {
        instance: u128,
    },
    /// Like `Subscribe`, for an Exact channel; credits remain those of `Credit`.
    SubscribeExact {
        channel: ChannelRef,
        lease_ms: u32,
        credits: u32,
    },
    /// Pure read of this connection's capabilities: no mutation, no WAL, replayable.
    GetCapabilities,
    /// Pure read: never creates (D180).
    ResolveChannel {
        name: String,
    },
    /// Explicit, idempotent creation; the only way to publish an Exact identity.
    CreateChannel {
        name: String,
    },
    /// The `channel_id`s of Exact `PushRequest`s are not carried on the wire (value 0 on decoding): the identity is `channel`.
    PushJobExact {
        channel: ChannelRef,
        req: PushRequest,
    },
    PushBatchExact {
        channel: ChannelRef,
        reqs: Vec<PushRequest>,
    },
    ClaimNextJobExact {
        channel: ChannelRef,
        lease_ms: u32,
        wait_ms: u32,
    },
    ClaimBatchExact {
        channel: ChannelRef,
        lease_ms: u32,
        max: u32,
        wait_ms: u32,
    },
    /// Reads a job within the `(channel, job_id)` scope.
    GetJobExact {
        channel: ChannelRef,
        job_id: u128,
    },
    /// Cancels a job within the `(channel, job_id)` scope.
    CancelJobExact {
        channel: ChannelRef,
        job_id: u128,
    },
    /// Statistics of a single Exact channel (no global aggregate).
    GetQueueStatsExact {
        channel: ChannelRef,
    },
}

/// Capability identifiers (C2.4-b). A client ignores identifiers it does not know.
pub mod cap {
    pub const MAX_REQUEST_BODY: u16 = 1;
    pub const MAX_PAYLOAD: u16 = 2;
    pub const MAX_RESPONSE_BODY: u16 = 3;
    pub const MAX_PUSH_BATCH: u16 = 4;
    pub const MAX_CLAIM_BATCH: u16 = 5;
    pub const MAX_ACK_BATCH: u16 = 6;
    /// Mask: bit 0 = legacy u16 identity, bit 1 = exact u32 identity.
    pub const CHANNEL_IDENTITY_MODES: u16 = 7;
    pub const LEGACY_ENABLED: u16 = 8;
    pub const ENRICHED_OPS: u16 = 9;
    pub const DISPATCH: u16 = 10;
    /// Value 1 when the Exact identity is announced: `BindExactInstance` is mandatory before any Exact frame (R12-1).
    pub const EXACT_SESSION_BIND: u16 = 11;
    pub const STATUS_UNSUPPORTED: u8 = 0;
    pub const STATUS_SUPPORTED: u8 = 1;
}

/// An announced capability. `status` is transmitted as is; a value unknown to the client means "indeterminate".
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CapabilityEntry {
    pub id: u16,
    pub status: u8,
    pub value: u64,
}

/// Response to `GetCapabilities`. `instance`: random 128-bit token drawn at server startup (0 = not provided).
/// Equality comparison only; **probabilistic** identity, never a uniqueness guarantee nor a proof of durability.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Capabilities {
    pub proto_version: u16,
    pub instance: u128,
    pub entries: Vec<CapabilityEntry>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Response {
    Capabilities(Capabilities),
    Subscribed,
    Bound,
    /// Pushed frame (type `msg::DISPATCH`), never a response to a request.
    Dispatch(Vec<ClaimedJob>),
    Pong,
    Authed,
    Push(PushOutcome),
    Claim(Option<ClaimedJob>),
    Ack,
    Nack,
    ExtendLease {
        lease_deadline: u64,
    },
    Job(JobView),
    /// Response to `GetJobExact`: full channel identity (4 bytes).
    JobExact(JobViewRef),
    Cancel,
    Wait {
        available: bool,
    },
    Stats(Stats),
    ClaimBatch(Vec<ClaimedJob>),
    /// One result per reservation, in request order: `None` if the ACK is accepted.
    AckBatch(Vec<Option<EngineError>>),
    /// One result per job, in request order.
    PushBatch(Vec<Result<PushOutcome, EngineError>>),
    /// Response to `ResolveChannel` / `CreateChannel`; `created` is true only for an actual creation by this request.
    Channel {
        channel: ChannelRef,
        created: bool,
    },
    Error(EngineError),
}

/// Exact reference on the wire: u32 with bit 31 set. A Legacy, null or out-of-domain reference is refused on decoding, never
/// reinterpreted (D179).
fn get_exact_ref(r: &mut Reader) -> Result<ChannelRef, ProtocolError> {
    let c = ChannelRef::from_wire(r.u32()?)
        .map_err(|_| ProtocolError::Malformed("invalid channel reference"))?;
    if c.is_exact() {
        Ok(c)
    } else {
        Err(ProtocolError::Malformed(
            "legacy channel reference in an exact message",
        ))
    }
}

fn get_name(r: &mut Reader) -> Result<String, ProtocolError> {
    String::from_utf8(r.bytes()?).map_err(|_| ProtocolError::Malformed("channel name is not utf-8"))
}

fn put_push_exact(b: &mut Vec<u8>, p: &PushRequest) {
    b.put_u128(p.job_id);
    b.push(p.priority);
    b.put_u32(p.max_attempts);
    b.put_u64(p.delay_ms);
    b.put_bytes(&p.partition_key);
    b.put_bytes(&p.payload);
}

fn get_push_exact(r: &mut Reader) -> Result<PushRequest, ProtocolError> {
    Ok(PushRequest {
        job_id: r.u128()?,
        channel_id: 0,
        priority: r.u8()?,
        max_attempts: r.u32()?,
        delay_ms: r.u64()?,
        partition_key: r.bytes()?,
        payload: r.bytes()?,
    })
}

fn put_push(b: &mut Vec<u8>, p: &PushRequest) {
    b.put_u128(p.job_id);
    b.put_u16(p.channel_id);
    b.push(p.priority);
    b.put_u32(p.max_attempts);
    b.put_u64(p.delay_ms);
    b.put_bytes(&p.partition_key);
    b.put_bytes(&p.payload);
}

fn get_push(r: &mut Reader) -> Result<PushRequest, ProtocolError> {
    Ok(PushRequest {
        job_id: r.u128()?,
        channel_id: r.u16()?,
        priority: r.u8()?,
        max_attempts: r.u32()?,
        delay_ms: r.u64()?,
        partition_key: r.bytes()?,
        payload: r.bytes()?,
    })
}

fn put_reservation(b: &mut Vec<u8>, r: &Reservation) {
    b.put_u128(r.job_id);
    b.put_u64(r.reservation_id);
    b.put_u64(r.fencing_token);
}

/// Body of a `Dispatch` frame built without an intermediate object: jobs are encoded one by one,
/// payload copied only once from the shard's storage.
pub struct DispatchBody {
    buf: Vec<u8>,
    count: u32,
}

impl Default for DispatchBody {
    fn default() -> Self {
        Self::new()
    }
}

impl DispatchBody {
    pub fn new() -> Self {
        let mut buf = Vec::with_capacity(4096);
        buf.put_u32(0);
        Self { buf, count: 0 }
    }

    pub fn push(&mut self, c: &solid_engine_core::ClaimMeta, payload: &[u8]) {
        self.buf.put_u128(c.job_id);
        self.buf.put_u64(c.reservation_id);
        self.buf.put_u64(c.fencing_token);
        self.buf.put_u64(c.lease_deadline);
        self.buf.put_u32(c.attempts);
        self.buf.put_bytes(payload);
        self.count += 1;
    }

    pub fn len(&self) -> usize {
        self.buf.len()
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub fn count(&self) -> usize {
        self.count as usize
    }

    pub fn into_frame(mut self, request_id: u64) -> crate::Frame {
        self.buf[..4].copy_from_slice(&self.count.to_le_bytes());
        crate::Frame {
            msg_type: msg::DISPATCH | msg::RESPONSE_BIT,
            flags: 0,
            request_id,
            body: self.buf,
        }
    }
}

fn put_claimed(b: &mut Vec<u8>, c: &ClaimedJob) {
    b.put_u128(c.job_id);
    b.put_u64(c.reservation_id);
    b.put_u64(c.fencing_token);
    b.put_u64(c.lease_deadline);
    b.put_u32(c.attempts);
    b.put_bytes(&c.payload);
}

fn get_claimed(r: &mut Reader) -> Result<ClaimedJob, ProtocolError> {
    Ok(ClaimedJob {
        job_id: r.u128()?,
        reservation_id: r.u64()?,
        fencing_token: r.u64()?,
        lease_deadline: r.u64()?,
        attempts: r.u32()?,
        payload: r.bytes()?,
    })
}

fn get_reservation(r: &mut Reader) -> Result<Reservation, ProtocolError> {
    Ok(Reservation {
        job_id: r.u128()?,
        reservation_id: r.u64()?,
        fencing_token: r.u64()?,
    })
}

impl Request {
    pub fn msg_type(&self) -> u8 {
        match self {
            Self::Ping => msg::PING,
            Self::Auth(_) => msg::AUTH,
            Self::PushJob(_) => msg::PUSH_JOB,
            Self::ClaimNextJob { .. } => msg::CLAIM_NEXT_JOB,
            Self::AckJob(_) => msg::ACK_JOB,
            Self::NackJob { .. } => msg::NACK_JOB,
            Self::ExtendLease { .. } => msg::EXTEND_LEASE,
            Self::GetJob { .. } => msg::GET_JOB,
            Self::CancelJob { .. } => msg::CANCEL_JOB,
            Self::WaitForJob { .. } => msg::WAIT_FOR_JOB,
            Self::GetQueueStats { .. } => msg::GET_QUEUE_STATS,
            Self::ClaimBatch { .. } => msg::CLAIM_BATCH,
            Self::AckBatch(_) => msg::ACK_BATCH,
            Self::PushBatch(_) => msg::PUSH_BATCH,
            Self::Subscribe { .. } => msg::SUBSCRIBE,
            Self::Credit { .. } => msg::CREDIT,
            Self::BindExactInstance { .. } => msg::BIND_EXACT_INSTANCE,
            Self::SubscribeExact { .. } => msg::SUBSCRIBE_EXACT,
            Self::GetCapabilities => msg::GET_CAPABILITIES,
            Self::ResolveChannel { .. } => msg::RESOLVE_CHANNEL,
            Self::CreateChannel { .. } => msg::CREATE_CHANNEL,
            Self::PushJobExact { .. } => msg::PUSH_JOB_EXACT,
            Self::PushBatchExact { .. } => msg::PUSH_BATCH_EXACT,
            Self::ClaimNextJobExact { .. } => msg::CLAIM_NEXT_JOB_EXACT,
            Self::ClaimBatchExact { .. } => msg::CLAIM_BATCH_EXACT,
            Self::GetJobExact { .. } => msg::GET_JOB_EXACT,
            Self::CancelJobExact { .. } => msg::CANCEL_JOB_EXACT,
            Self::GetQueueStatsExact { .. } => msg::GET_QUEUE_STATS_EXACT,
        }
    }

    pub fn encode_body(&self) -> Vec<u8> {
        let mut b = Vec::new();
        match self {
            Self::Ping => {}
            Self::Auth(t) => b.put_bytes(t),
            Self::PushJob(p) => put_push(&mut b, p),
            Self::PushBatch(ps) => {
                b.put_u32(ps.len() as u32);
                for p in ps {
                    put_push(&mut b, p);
                }
            }
            Self::ClaimNextJob {
                channel_id,
                lease_ms,
                wait_ms,
            } => {
                b.put_u16(*channel_id);
                b.put_u32(*lease_ms);
                b.put_u32(*wait_ms);
            }
            Self::AckJob(r) => put_reservation(&mut b, r),
            Self::NackJob { reservation, kind } => {
                put_reservation(&mut b, reservation);
                match kind {
                    NackKind::Fail => {
                        b.push(NACK_FAIL);
                        b.put_u64(0);
                    }
                    NackKind::Retry { delay_ms } => {
                        b.push(0);
                        b.put_u64(delay_ms.unwrap_or(DELAY_FROM_POLICY));
                    }
                }
            }
            Self::ExtendLease {
                reservation,
                lease_ms,
            } => {
                put_reservation(&mut b, reservation);
                b.put_u32(*lease_ms);
            }
            Self::GetJob { job_id } | Self::CancelJob { job_id } => b.put_u128(*job_id),
            Self::WaitForJob {
                channel_id,
                timeout_ms,
            } => {
                b.put_u16(*channel_id);
                b.put_u32(*timeout_ms);
            }
            Self::GetQueueStats { channel_id } => {
                b.push(channel_id.is_some() as u8);
                b.put_u16(channel_id.unwrap_or(0));
            }
            Self::ClaimBatch {
                channel_id,
                lease_ms,
                max,
                wait_ms,
            } => {
                b.put_u16(*channel_id);
                b.put_u32(*lease_ms);
                b.put_u32(*max);
                b.put_u32(*wait_ms);
            }
            Self::AckBatch(rs) => {
                b.put_u32(rs.len() as u32);
                for r in rs {
                    put_reservation(&mut b, r);
                }
            }
            Self::Subscribe {
                channel_id,
                lease_ms,
                credits,
            } => {
                b.put_u16(*channel_id);
                b.put_u32(*lease_ms);
                b.put_u32(*credits);
            }
            Self::Credit { credits } => b.put_u32(*credits),
            Self::BindExactInstance { instance } => b.put_u128(*instance),
            Self::SubscribeExact {
                channel,
                lease_ms,
                credits,
            } => {
                b.put_u32(channel.to_wire());
                b.put_u32(*lease_ms);
                b.put_u32(*credits);
            }
            Self::GetCapabilities => {}
            Self::ResolveChannel { name } | Self::CreateChannel { name } => {
                b.put_bytes(name.as_bytes())
            }
            Self::PushJobExact { channel, req } => {
                b.put_u32(channel.to_wire());
                put_push_exact(&mut b, req);
            }
            Self::PushBatchExact { channel, reqs } => {
                b.put_u32(channel.to_wire());
                b.put_u32(reqs.len() as u32);
                for p in reqs {
                    put_push_exact(&mut b, p);
                }
            }
            Self::ClaimNextJobExact {
                channel,
                lease_ms,
                wait_ms,
            } => {
                b.put_u32(channel.to_wire());
                b.put_u32(*lease_ms);
                b.put_u32(*wait_ms);
            }
            Self::ClaimBatchExact {
                channel,
                lease_ms,
                max,
                wait_ms,
            } => {
                b.put_u32(channel.to_wire());
                b.put_u32(*lease_ms);
                b.put_u32(*max);
                b.put_u32(*wait_ms);
            }
            Self::GetJobExact { channel, job_id } | Self::CancelJobExact { channel, job_id } => {
                b.put_u32(channel.to_wire());
                b.put_u128(*job_id);
            }
            Self::GetQueueStatsExact { channel } => b.put_u32(channel.to_wire()),
        }
        b
    }

    pub fn decode(msg_type: u8, body: &[u8]) -> Result<Self, ProtocolError> {
        let mut r = Reader::new(body);
        let req = match msg_type {
            msg::PING => Self::Ping,
            msg::AUTH => Self::Auth(r.bytes()?),
            msg::PUSH_JOB => Self::PushJob(get_push(&mut r)?),
            msg::PUSH_BATCH => {
                let n = r.u32()? as usize;
                // At least 39 bytes per job (fixed fields + two length prefixes).
                if n > body.len() / 39 {
                    return Err(ProtocolError::Malformed("batch count exceeds body"));
                }
                let mut ps = Vec::with_capacity(n);
                for _ in 0..n {
                    ps.push(get_push(&mut r)?);
                }
                Self::PushBatch(ps)
            }
            msg::CLAIM_NEXT_JOB => Self::ClaimNextJob {
                channel_id: r.u16()?,
                lease_ms: r.u32()?,
                wait_ms: r.u32()?,
            },
            msg::ACK_JOB => Self::AckJob(get_reservation(&mut r)?),
            msg::NACK_JOB => {
                let reservation = get_reservation(&mut r)?;
                let (flags, delay) = (r.u8()?, r.u64()?);
                let kind = if flags & NACK_FAIL != 0 {
                    NackKind::Fail
                } else {
                    NackKind::Retry {
                        delay_ms: (delay != DELAY_FROM_POLICY).then_some(delay),
                    }
                };
                Self::NackJob { reservation, kind }
            }
            msg::EXTEND_LEASE => Self::ExtendLease {
                reservation: get_reservation(&mut r)?,
                lease_ms: r.u32()?,
            },
            msg::GET_JOB => Self::GetJob { job_id: r.u128()? },
            msg::CANCEL_JOB => Self::CancelJob { job_id: r.u128()? },
            msg::WAIT_FOR_JOB => Self::WaitForJob {
                channel_id: r.u16()?,
                timeout_ms: r.u32()?,
            },
            msg::GET_QUEUE_STATS => {
                let (has, ch) = (r.u8()?, r.u16()?);
                Self::GetQueueStats {
                    channel_id: (has != 0).then_some(ch),
                }
            }
            msg::CLAIM_BATCH => Self::ClaimBatch {
                channel_id: r.u16()?,
                lease_ms: r.u32()?,
                max: r.u32()?,
                wait_ms: r.u32()?,
            },
            msg::ACK_BATCH => {
                let n = r.u32()? as usize;
                // 32 bytes per reservation: bounds the Vec by the real size of the body.
                if n > body.len() / 32 {
                    return Err(ProtocolError::Malformed("batch count exceeds body"));
                }
                let mut rs = Vec::with_capacity(n);
                for _ in 0..n {
                    rs.push(get_reservation(&mut r)?);
                }
                Self::AckBatch(rs)
            }
            msg::SUBSCRIBE => Self::Subscribe {
                channel_id: r.u16()?,
                lease_ms: r.u32()?,
                credits: r.u32()?,
            },
            msg::CREDIT => Self::Credit { credits: r.u32()? },
            msg::BIND_EXACT_INSTANCE => Self::BindExactInstance {
                instance: r.u128()?,
            },
            msg::SUBSCRIBE_EXACT => Self::SubscribeExact {
                channel: get_exact_ref(&mut r)?,
                lease_ms: r.u32()?,
                credits: r.u32()?,
            },
            msg::GET_CAPABILITIES => Self::GetCapabilities,
            msg::RESOLVE_CHANNEL => Self::ResolveChannel {
                name: get_name(&mut r)?,
            },
            msg::CREATE_CHANNEL => Self::CreateChannel {
                name: get_name(&mut r)?,
            },
            msg::PUSH_JOB_EXACT => Self::PushJobExact {
                channel: get_exact_ref(&mut r)?,
                req: get_push_exact(&mut r)?,
            },
            msg::PUSH_BATCH_EXACT => {
                let channel = get_exact_ref(&mut r)?;
                let n = r.u32()? as usize;
                // At least 37 bytes per job (fixed fields + two length prefixes).
                if n > body.len() / 37 {
                    return Err(ProtocolError::Malformed("batch count exceeds body"));
                }
                let mut reqs = Vec::with_capacity(n);
                for _ in 0..n {
                    reqs.push(get_push_exact(&mut r)?);
                }
                Self::PushBatchExact { channel, reqs }
            }
            msg::CLAIM_NEXT_JOB_EXACT => Self::ClaimNextJobExact {
                channel: get_exact_ref(&mut r)?,
                lease_ms: r.u32()?,
                wait_ms: r.u32()?,
            },
            msg::CLAIM_BATCH_EXACT => Self::ClaimBatchExact {
                channel: get_exact_ref(&mut r)?,
                lease_ms: r.u32()?,
                max: r.u32()?,
                wait_ms: r.u32()?,
            },
            msg::GET_JOB_EXACT => Self::GetJobExact {
                channel: get_exact_ref(&mut r)?,
                job_id: r.u128()?,
            },
            msg::CANCEL_JOB_EXACT => Self::CancelJobExact {
                channel: get_exact_ref(&mut r)?,
                job_id: r.u128()?,
            },
            msg::GET_QUEUE_STATS_EXACT => Self::GetQueueStatsExact {
                channel: get_exact_ref(&mut r)?,
            },
            _ => return Err(ProtocolError::Malformed("unknown message type")),
        };
        r.finish()?;
        Ok(req)
    }

    pub fn to_frame(&self, request_id: u64) -> Frame {
        Frame {
            msg_type: self.msg_type(),
            flags: 0,
            request_id,
            body: self.encode_body(),
        }
    }
}

impl Response {
    pub fn msg_type(&self, request_type: u8) -> u8 {
        match self {
            Self::Error(_) => msg::ERROR,
            _ => request_type | msg::RESPONSE_BIT,
        }
    }

    pub fn encode_body(&self) -> Vec<u8> {
        let mut b = Vec::new();
        match self {
            Self::Pong
            | Self::Authed
            | Self::Ack
            | Self::Nack
            | Self::Cancel
            | Self::Subscribed
            | Self::Bound => {}
            Self::Push(o) => {
                b.put_u128(o.job_id);
                b.push(o.duplicate as u8);
            }
            Self::Claim(None) => b.push(0),
            Self::Claim(Some(c)) => {
                b.push(1);
                put_claimed(&mut b, c);
            }
            Self::ExtendLease { lease_deadline } => b.put_u64(*lease_deadline),
            Self::Job(j) => {
                b.put_u128(j.job_id);
                b.put_u16(j.channel_id);
                b.push(j.state as u8);
                b.push(j.priority);
                b.put_u32(j.attempts);
                b.put_u32(j.max_attempts);
                b.put_u64(j.fencing_token);
                b.put_u64(j.lease_deadline);
                b.put_u64(j.scheduled_at);
                b.put_u64(j.created_at);
                b.put_u32(j.payload_length);
            }
            Self::JobExact(j) => {
                b.put_u128(j.job_id);
                b.put_u32(j.channel.to_wire());
                b.push(j.state as u8);
                b.push(j.priority);
                b.put_u32(j.attempts);
                b.put_u32(j.max_attempts);
                b.put_u64(j.fencing_token);
                b.put_u64(j.lease_deadline);
                b.put_u64(j.scheduled_at);
                b.put_u64(j.created_at);
                b.put_u32(j.payload_length);
            }
            Self::Capabilities(c) => {
                b.put_u16(c.proto_version);
                b.put_u128(c.instance);
                b.put_u16(c.entries.len() as u16);
                for e in &c.entries {
                    b.put_u16(e.id);
                    b.push(e.status);
                    b.put_u64(e.value);
                }
            }
            Self::Wait { available } => b.push(*available as u8),
            Self::Stats(s) => {
                for v in [
                    s.ready,
                    s.claimed,
                    s.scheduled,
                    s.completed,
                    s.dead,
                    s.cancelled,
                    s.pushed,
                    s.claims,
                    s.acks,
                    s.nacks,
                    s.lease_expirations,
                ] {
                    b.put_u64(v);
                }
            }
            Self::ClaimBatch(jobs) | Self::Dispatch(jobs) => {
                b.put_u32(jobs.len() as u32);
                for c in jobs {
                    put_claimed(&mut b, c);
                }
            }
            Self::PushBatch(results) => {
                b.put_u32(results.len() as u32);
                for res in results {
                    match res {
                        Ok(o) => {
                            b.push(0);
                            b.put_u128(o.job_id);
                            b.push(o.duplicate as u8);
                        }
                        Err(e) => {
                            b.push(1);
                            b.put_u16(e.code as u16);
                            b.put_bytes(e.message.as_bytes());
                        }
                    }
                }
            }
            Self::AckBatch(results) => {
                b.put_u32(results.len() as u32);
                for res in results {
                    match res {
                        None => b.push(0),
                        Some(e) => {
                            b.push(1);
                            b.put_u16(e.code as u16);
                            b.put_bytes(e.message.as_bytes());
                        }
                    }
                }
            }
            Self::Channel { channel, created } => {
                b.put_u32(channel.to_wire());
                b.push(*created as u8);
            }
            Self::Error(e) => {
                b.put_u16(e.code as u16);
                b.put_bytes(e.message.as_bytes());
            }
        }
        b
    }

    pub fn to_frame(&self, request_type: u8, request_id: u64) -> Frame {
        Frame {
            msg_type: self.msg_type(request_type),
            flags: 0,
            request_id,
            body: self.encode_body(),
        }
    }

    pub fn decode(msg_type: u8, body: &[u8]) -> Result<Self, ProtocolError> {
        Self::decode_with_raw_codes(msg_type, body, &mut Vec::new())
    }

    /// Like `decode`, and appends to `raw_codes`, in wire order, the raw numeric code of each decoded error
    /// (error response, or per-element error of PushBatch/AckBatch). `EngineError` keeps its historical fallback.
    pub fn decode_with_raw_codes(
        msg_type: u8,
        body: &[u8],
        raw_codes: &mut Vec<u16>,
    ) -> Result<Self, ProtocolError> {
        let mut r = Reader::new(body);
        let resp = if msg_type == msg::ERROR {
            let raw = r.u16()?;
            raw_codes.push(raw);
            let code = ErrorCode::from_u16(raw);
            let message = String::from_utf8_lossy(&r.bytes()?).into_owned();
            Self::Error(EngineError::new(code, message))
        } else {
            match msg_type & !msg::RESPONSE_BIT {
                msg::PING => Self::Pong,
                msg::AUTH => Self::Authed,
                msg::PUSH_JOB | msg::PUSH_JOB_EXACT => Self::Push(PushOutcome {
                    job_id: r.u128()?,
                    duplicate: r.u8()? != 0,
                }),
                msg::CLAIM_NEXT_JOB | msg::CLAIM_NEXT_JOB_EXACT => {
                    if r.u8()? == 0 {
                        Self::Claim(None)
                    } else {
                        Self::Claim(Some(get_claimed(&mut r)?))
                    }
                }
                msg::ACK_JOB => Self::Ack,
                msg::NACK_JOB => Self::Nack,
                msg::EXTEND_LEASE => Self::ExtendLease {
                    lease_deadline: r.u64()?,
                },
                msg::GET_JOB => Self::Job(JobView {
                    job_id: r.u128()?,
                    channel_id: r.u16()?,
                    state: JobState::from_u8(r.u8()?)
                        .ok_or(ProtocolError::Malformed("bad job state"))?,
                    priority: r.u8()?,
                    attempts: r.u32()?,
                    max_attempts: r.u32()?,
                    fencing_token: r.u64()?,
                    lease_deadline: r.u64()?,
                    scheduled_at: r.u64()?,
                    created_at: r.u64()?,
                    payload_length: r.u32()?,
                }),
                msg::GET_JOB_EXACT => {
                    let job_id = r.u128()?;
                    let channel = ChannelRef::from_wire(r.u32()?)
                        .map_err(|_| ProtocolError::Malformed("invalid channel reference"))?;
                    if !channel.is_exact() {
                        return Err(ProtocolError::Malformed("invalid channel reference"));
                    }
                    Self::JobExact(JobViewRef {
                        job_id,
                        channel,
                        state: JobState::from_u8(r.u8()?)
                            .ok_or(ProtocolError::Malformed("bad job state"))?,
                        priority: r.u8()?,
                        attempts: r.u32()?,
                        max_attempts: r.u32()?,
                        fencing_token: r.u64()?,
                        lease_deadline: r.u64()?,
                        scheduled_at: r.u64()?,
                        created_at: r.u64()?,
                        payload_length: r.u32()?,
                    })
                }
                msg::CANCEL_JOB | msg::CANCEL_JOB_EXACT => Self::Cancel,
                msg::WAIT_FOR_JOB => Self::Wait {
                    available: r.u8()? != 0,
                },
                msg::GET_QUEUE_STATS | msg::GET_QUEUE_STATS_EXACT => Self::Stats(Stats {
                    ready: r.u64()?,
                    claimed: r.u64()?,
                    scheduled: r.u64()?,
                    completed: r.u64()?,
                    dead: r.u64()?,
                    cancelled: r.u64()?,
                    pushed: r.u64()?,
                    claims: r.u64()?,
                    acks: r.u64()?,
                    nacks: r.u64()?,
                    lease_expirations: r.u64()?,
                }),
                msg::CLAIM_BATCH | msg::CLAIM_BATCH_EXACT | msg::DISPATCH => {
                    let n = r.u32()? as usize;
                    // At least 44 bytes per reserved job.
                    if n > body.len() / 44 {
                        return Err(ProtocolError::Malformed("batch count exceeds body"));
                    }
                    let mut jobs = Vec::with_capacity(n);
                    for _ in 0..n {
                        jobs.push(get_claimed(&mut r)?);
                    }
                    if msg_type & !msg::RESPONSE_BIT == msg::DISPATCH {
                        Self::Dispatch(jobs)
                    } else {
                        Self::ClaimBatch(jobs)
                    }
                }
                msg::SUBSCRIBE | msg::SUBSCRIBE_EXACT => Self::Subscribed,
                msg::BIND_EXACT_INSTANCE => Self::Bound,
                msg::RESOLVE_CHANNEL | msg::CREATE_CHANNEL => {
                    let channel = get_exact_ref(&mut r)?;
                    let created = match r.u8()? {
                        0 => false,
                        1 => true,
                        _ => return Err(ProtocolError::Malformed("invalid created flag")),
                    };
                    Self::Channel { channel, created }
                }
                msg::GET_CAPABILITIES => {
                    let (proto_version, instance, n) = (r.u16()?, r.u128()?, r.u16()? as usize);
                    // 11 bytes per entry.
                    if n > body.len() / 11 {
                        return Err(ProtocolError::Malformed("capability count exceeds body"));
                    }
                    let mut entries = Vec::with_capacity(n);
                    for _ in 0..n {
                        entries.push(CapabilityEntry {
                            id: r.u16()?,
                            status: r.u8()?,
                            value: r.u64()?,
                        });
                    }
                    Self::Capabilities(Capabilities {
                        proto_version,
                        instance,
                        entries,
                    })
                }
                msg::PUSH_BATCH | msg::PUSH_BATCH_EXACT => {
                    let n = r.u32()? as usize;
                    if n > body.len() {
                        return Err(ProtocolError::Malformed("batch count exceeds body"));
                    }
                    let mut results = Vec::with_capacity(n);
                    for _ in 0..n {
                        results.push(if r.u8()? == 0 {
                            Ok(PushOutcome {
                                job_id: r.u128()?,
                                duplicate: r.u8()? != 0,
                            })
                        } else {
                            let raw = r.u16()?;
                            raw_codes.push(raw);
                            let code = ErrorCode::from_u16(raw);
                            let message = String::from_utf8_lossy(&r.bytes()?).into_owned();
                            Err(EngineError::new(code, message))
                        });
                    }
                    Self::PushBatch(results)
                }
                msg::ACK_BATCH => {
                    let n = r.u32()? as usize;
                    if n > body.len() {
                        return Err(ProtocolError::Malformed("batch count exceeds body"));
                    }
                    let mut results = Vec::with_capacity(n);
                    for _ in 0..n {
                        results.push(if r.u8()? == 0 {
                            None
                        } else {
                            let raw = r.u16()?;
                            raw_codes.push(raw);
                            let code = ErrorCode::from_u16(raw);
                            let message = String::from_utf8_lossy(&r.bytes()?).into_owned();
                            Some(EngineError::new(code, message))
                        });
                    }
                    Self::AckBatch(results)
                }
                _ => return Err(ProtocolError::Malformed("unknown response type")),
            }
        };
        r.finish()?;
        Ok(resp)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::{read_frame, write_frame};

    #[test]
    fn unknown_error_code_is_preserved_raw() {
        let mut body = Vec::new();
        body.extend_from_slice(&777u16.to_le_bytes());
        body.extend_from_slice(&3u32.to_le_bytes());
        body.extend_from_slice(b"new");
        // the historical decoder keeps its documented fallback
        assert!(
            matches!(Response::decode(msg::ERROR, &body).unwrap(), Response::Error(x) if x.code == ErrorCode::Internal)
        );
        let mut raws = Vec::new();
        Response::decode_with_raw_codes(msg::ERROR, &body, &mut raws).unwrap();
        assert_eq!(raws, vec![777]);
    }

    #[test]
    fn raw_codes_follow_batch_error_order() {
        let mut body = 3u32.to_le_bytes().to_vec();
        for (ok, raw) in [(1u8, 555u16), (0, 0), (1, 3)] {
            body.push(ok);
            if ok == 1 {
                body.extend_from_slice(&raw.to_le_bytes());
                body.extend_from_slice(&1u32.to_le_bytes());
                body.push(b'm');
            }
        }
        let mut raws = Vec::new();
        let r =
            Response::decode_with_raw_codes(msg::ACK_BATCH | msg::RESPONSE_BIT, &body, &mut raws)
                .unwrap();
        assert_eq!(raws, vec![555, 3]);
        assert!(matches!(r, Response::AckBatch(v) if v.len() == 3 && v[1].is_none()));
    }

    #[test]
    fn request_roundtrip_through_frame() {
        let req = Request::PushJob(PushRequest {
            job_id: 42,
            channel_id: 3,
            priority: 5,
            max_attempts: 2,
            delay_ms: 10,
            partition_key: b"k".to_vec(),
            payload: vec![1, 2, 3],
        });
        let mut wire = Vec::new();
        write_frame(&mut wire, &req.to_frame(9)).unwrap();
        let f = read_frame(&mut wire.as_slice(), 1024).unwrap();
        assert_eq!(f.request_id, 9);
        assert_eq!(Request::decode(f.msg_type, &f.body).unwrap(), req);
    }

    /// The bytes come one by one, and a signal interrupts the wait for each of them.
    #[test]
    fn a_frame_survives_interrupted_reads() {
        struct Interrupted<'a>(&'a [u8], bool);
        impl std::io::Read for Interrupted<'_> {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                self.1 = !self.1;
                if self.1 {
                    return Err(std::io::ErrorKind::Interrupted.into());
                }
                std::io::Read::read(&mut self.0, &mut buf[..1])
            }
        }
        let frame = Request::GetJob { job_id: 1 }.to_frame(9);
        let mut wire = Vec::new();
        write_frame(&mut wire, &frame).unwrap();
        let mut reader = Interrupted(&wire, false);
        let read = read_frame(&mut reader, 1024).unwrap();
        assert_eq!((read.request_id, read.body), (9, frame.body));
        assert!(matches!(
            read_frame(&mut reader, 1024),
            Err(ProtocolError::Eof)
        ));
    }

    #[test]
    fn corrupted_frame_and_oversize_are_rejected() {
        let mut wire = Vec::new();
        write_frame(&mut wire, &Request::Ping.to_frame(1)).unwrap();
        let mut bad = wire.clone();
        bad[9] ^= 0xFF;
        assert!(matches!(
            read_frame(&mut bad.as_slice(), 1024),
            Err(ProtocolError::ChecksumMismatch)
        ));

        let big = Request::GetJob { job_id: 1 }.to_frame(1);
        let mut wire = Vec::new();
        write_frame(&mut wire, &big).unwrap();
        assert!(matches!(
            read_frame(&mut wire.as_slice(), 4),
            Err(ProtocolError::TooLarge(16))
        ));
    }

    #[test]
    fn response_roundtrip() {
        let resp = Response::Error(EngineError::new(ErrorCode::StaleReservation, "nope"));
        let f = resp.to_frame(msg::ACK_JOB, 1);
        assert_eq!(Response::decode(f.msg_type, &f.body).unwrap(), resp);
        let resp = Response::Stats(Stats {
            ready: 1,
            acks: 4,
            ..Default::default()
        });
        let f = resp.to_frame(msg::GET_QUEUE_STATS, 1);
        assert_eq!(Response::decode(f.msg_type, &f.body).unwrap(), resp);
    }

    #[test]
    fn push_batch_roundtrip() {
        let push = |id: u128| PushRequest {
            job_id: id,
            channel_id: 2,
            priority: 5,
            max_attempts: 3,
            delay_ms: 0,
            partition_key: b"k".to_vec(),
            payload: vec![id as u8; 7],
        };
        let req = Request::PushBatch(vec![push(1), push(2), push(3)]);
        let f = req.to_frame(9);
        assert_eq!(Request::decode(f.msg_type, &f.body).unwrap(), req);
        let resp = Response::PushBatch(vec![
            Ok(PushOutcome {
                job_id: 1,
                duplicate: false,
            }),
            Err(EngineError::new(ErrorCode::BadRequest, "payload too large")),
            Ok(PushOutcome {
                job_id: 3,
                duplicate: true,
            }),
        ]);
        let body = resp.encode_body();
        assert_eq!(
            Response::decode(msg::PUSH_BATCH | msg::RESPONSE_BIT, &body).unwrap(),
            resp
        );
        // A forged counter must not allocate.
        assert!(Request::decode(msg::PUSH_BATCH, &u32::MAX.to_le_bytes()).is_err());
    }

    #[test]
    fn batch_roundtrip() {
        let req = Request::AckBatch(vec![
            Reservation {
                job_id: 1,
                reservation_id: 2,
                fencing_token: 3
            };
            3
        ]);
        let f = req.to_frame(1);
        assert_eq!(Request::decode(f.msg_type, &f.body).unwrap(), req);
        let req = Request::ClaimBatch {
            channel_id: 1,
            lease_ms: 2,
            max: 3,
            wait_ms: 4,
        };
        let f = req.to_frame(1);
        assert_eq!(Request::decode(f.msg_type, &f.body).unwrap(), req);
        let job = ClaimedJob {
            job_id: 7,
            reservation_id: 8,
            fencing_token: 9,
            lease_deadline: 10,
            attempts: 1,
            payload: vec![1, 2],
        };
        let resp = Response::ClaimBatch(vec![job.clone(), job]);
        let f = resp.to_frame(msg::CLAIM_BATCH, 1);
        assert_eq!(Response::decode(f.msg_type, &f.body).unwrap(), resp);
        let resp = Response::AckBatch(vec![
            None,
            Some(EngineError::new(ErrorCode::StaleReservation, "old")),
        ]);
        let f = resp.to_frame(msg::ACK_BATCH, 1);
        assert_eq!(Response::decode(f.msg_type, &f.body).unwrap(), resp);
        // A forged counter must not trigger a giant allocation.
        assert!(Request::decode(msg::ACK_BATCH, &u32::MAX.to_be_bytes()).is_err());
    }

    fn exact(n: u32) -> ChannelRef {
        ChannelRef::exact(n).unwrap()
    }

    /// C2.4-c3-e: frozen discriminants (19 to 24); those from 1 to 18 are unchanged.
    #[test]
    fn exact_message_discriminants_are_frozen() {
        assert_eq!(
            [
                msg::GET_CAPABILITIES,
                msg::RESOLVE_CHANNEL,
                msg::CREATE_CHANNEL,
                msg::PUSH_JOB_EXACT,
                msg::PUSH_BATCH_EXACT,
                msg::CLAIM_NEXT_JOB_EXACT,
                msg::CLAIM_BATCH_EXACT
            ],
            [18, 19, 20, 21, 22, 23, 24]
        );
    }

    /// Hand-written bytes (bypassing the encoder): wire u32 LE with bit 31 set.
    #[test]
    fn exact_frames_have_frozen_wire_bytes() {
        let claim = Request::ClaimBatchExact {
            channel: exact(5),
            lease_ms: 1000,
            max: 10,
            wait_ms: 7,
        };
        assert_eq!(
            claim.encode_body(),
            [5, 0, 0, 0x80, 0xE8, 3, 0, 0, 10, 0, 0, 0, 7, 0, 0, 0]
        );
        let resolve = Request::ResolveChannel { name: "ab".into() };
        assert_eq!(resolve.encode_body(), [2, 0, 0, 0, b'a', b'b'][..]);
        let resp = Response::Channel {
            channel: exact(1),
            created: true,
        };
        assert_eq!(resp.encode_body(), [1, 0, 0, 0x80, 1]);
        let push = Request::PushJobExact {
            channel: exact(2),
            req: PushRequest {
                job_id: 9,
                channel_id: 77,
                priority: 3,
                max_attempts: 4,
                delay_ms: 5,
                partition_key: vec![],
                payload: vec![0xAA],
            },
        };
        let mut want = vec![2, 0, 0, 0x80, 9];
        want.extend([0u8; 15]);
        want.extend([
            3, 4, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0xAA,
        ]);
        assert_eq!(
            push.encode_body(),
            want,
            "le channel_id u16 n'est jamais porté par une trame Exact"
        );
    }

    #[test]
    fn exact_requests_and_responses_round_trip() {
        let p = |id| PushRequest {
            job_id: id,
            channel_id: 0,
            priority: 1,
            max_attempts: 2,
            delay_ms: 3,
            partition_key: b"k".to_vec(),
            payload: vec![9; 5],
        };
        let reqs = [
            Request::ResolveChannel {
                name: "billing".into(),
            },
            Request::CreateChannel { name: "é".into() },
            Request::PushJobExact {
                channel: exact(7),
                req: p(1),
            },
            Request::PushBatchExact {
                channel: exact(7),
                reqs: vec![p(1), p(2)],
            },
            Request::ClaimNextJobExact {
                channel: exact(EXACT_MAX_ID),
                lease_ms: 1,
                wait_ms: 2,
            },
            Request::ClaimBatchExact {
                channel: exact(1),
                lease_ms: 1,
                max: 2,
                wait_ms: 3,
            },
        ];
        for r in reqs {
            let f = r.to_frame(1);
            assert_eq!(Request::decode(f.msg_type, &f.body).unwrap(), r);
        }
        let resp = Response::Channel {
            channel: exact(3),
            created: false,
        };
        let f = resp.to_frame(msg::RESOLVE_CHANNEL, 1);
        assert_eq!(f.msg_type, msg::RESOLVE_CHANNEL | msg::RESPONSE_BIT);
        assert_eq!(Response::decode(f.msg_type, &f.body).unwrap(), resp);
        let f = Response::Push(PushOutcome {
            job_id: 4,
            duplicate: true,
        })
        .to_frame(msg::PUSH_JOB_EXACT, 1);
        assert_eq!(
            Response::decode(f.msg_type, &f.body).unwrap(),
            Response::Push(PushOutcome {
                job_id: 4,
                duplicate: true
            })
        );
    }
    const EXACT_MAX_ID: u32 = 0x7FFF_FFFF;

    /// Refusal on decoding, before any effect: Legacy in an Exact frame, null identity, bit 31 alone, invalid UTF-8, forged counter.
    #[test]
    fn exact_frames_reject_non_exact_or_invalid_references() {
        let tail = [1u8, 0, 0, 0, 2, 0, 0, 0];
        let body = |wire: u32| [&wire.to_le_bytes()[..], &tail[..]].concat();
        for wire in [0u32, 1, 65535, 0x8000_0000, 65536] {
            assert!(
                Request::decode(msg::CLAIM_NEXT_JOB_EXACT, &body(wire)).is_err(),
                "wire {wire:#x}"
            );
            assert!(
                Request::decode(
                    msg::CLAIM_BATCH_EXACT,
                    &[&wire.to_le_bytes()[..], &[0u8; 12]].concat()
                )
                .is_err(),
                "wire {wire:#x}"
            );
        }
        assert!(Request::decode(msg::CLAIM_NEXT_JOB_EXACT, &body(0x8000_0001)).is_ok());
        assert!(Request::decode(msg::RESOLVE_CHANNEL, &[1, 0, 0, 0, 0xFF]).is_err());
        let mut forged = 0x8000_0001u32.to_le_bytes().to_vec();
        forged.extend(u32::MAX.to_le_bytes());
        assert!(Request::decode(msg::PUSH_BATCH_EXACT, &forged).is_err());
        assert!(
            Response::decode(msg::CREATE_CHANNEL | msg::RESPONSE_BIT, &[1, 0, 0, 0, 0]).is_err(),
            "réponse Legacy refusée"
        );
        assert!(
            Response::decode(msg::CREATE_CHANNEL | msg::RESPONSE_BIT, &[1, 0, 0, 0x80, 2]).is_err()
        );
    }

    #[test]
    fn c3g_bind_and_subscribe_exact_frames_are_frozen() {
        assert_eq!((msg::BIND_EXACT_INSTANCE, msg::SUBSCRIBE_EXACT), (28, 29));
        let bind = Request::BindExactInstance {
            instance: 0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10,
        };
        assert_eq!(
            bind.encode_body(),
            0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10u128.to_le_bytes()
        );
        assert_eq!(Request::decode(28, &bind.encode_body()).unwrap(), bind);
        assert!(Request::decode(28, &[0u8; 15]).is_err());
        let sub = Request::SubscribeExact {
            channel: ChannelRef::exact(5).unwrap(),
            lease_ms: 9,
            credits: 3,
        };
        assert_eq!(sub.encode_body(), [5, 0, 0, 0x80, 9, 0, 0, 0, 3, 0, 0, 0]);
        assert_eq!(Request::decode(29, &sub.encode_body()).unwrap(), sub);
        for wire in [0u32, 1, 0x8000_0000] {
            let mut b = wire.to_le_bytes().to_vec();
            b.extend([0u8; 8]);
            assert!(Request::decode(29, &b).is_err(), "wire {wire:#x}");
        }
        assert_eq!(
            Response::decode(28 | msg::RESPONSE_BIT, &[]).unwrap(),
            Response::Bound
        );
        assert_eq!(
            Response::decode(29 | msg::RESPONSE_BIT, &[]).unwrap(),
            Response::Subscribed
        );
    }

    #[test]
    fn c3f_exact_frames_are_frozen_and_reject_invalid_references() {
        let ch = ChannelRef::exact(5).unwrap();
        let get = Request::GetJobExact {
            channel: ch,
            job_id: 7,
        };
        let mut want = vec![5, 0, 0, 0x80];
        want.extend_from_slice(&7u128.to_le_bytes());
        assert_eq!(
            (
                msg::GET_JOB_EXACT,
                msg::CANCEL_JOB_EXACT,
                msg::GET_QUEUE_STATS_EXACT
            ),
            (25, 26, 27)
        );
        assert_eq!(get.encode_body(), want);
        assert_eq!(Request::decode(25, &want).unwrap(), get);
        assert_eq!(
            Request::GetQueueStatsExact { channel: ch }.encode_body(),
            [5, 0, 0, 0x80]
        );
        for wire in [0u32, 1, 65535, 0x8000_0000] {
            let mut b = wire.to_le_bytes().to_vec();
            b.extend_from_slice(&7u128.to_le_bytes());
            assert!(
                Request::decode(25, &b).is_err() && Request::decode(26, &b).is_err(),
                "wire {wire:#x}"
            );
            assert!(Request::decode(27, &wire.to_le_bytes()).is_err());
        }
        let v = JobViewRef {
            job_id: 7,
            channel: ch,
            state: JobState::Ready,
            priority: 1,
            attempts: 2,
            max_attempts: 3,
            fencing_token: 4,
            lease_deadline: 5,
            scheduled_at: 6,
            created_at: 8,
            payload_length: 9,
        };
        let body = Response::JobExact(v).encode_body();
        assert_eq!(
            &body[16..20],
            &[5, 0, 0, 0x80],
            "référence sur 4 octets, jamais tronquée"
        );
        assert_eq!(
            Response::decode(25 | msg::RESPONSE_BIT, &body).unwrap(),
            Response::JobExact(v)
        );
        let mut bad = body.clone();
        bad[16..20].copy_from_slice(&1u32.to_le_bytes());
        assert!(Response::decode(25 | msg::RESPONSE_BIT, &bad).is_err());
    }
}
