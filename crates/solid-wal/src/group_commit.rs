//! Group commit: the records of a batch receive consecutive sequences, are encoded in a single buffer and written
//! with a single `write`.

use crate::fault;
#[cfg(feature = "levelc-fault")]
use crate::fault::levelc;
use crate::record::Frame;
use crate::writer::Writer;
use std::io::{self, Write};

/// Batch being encoded; nothing is written before [`Batch::commit`] (dropping it has no effect).
pub struct Batch<'w> {
    writer: &'w mut Writer,
    buf: Vec<u8>,
    first_seq: u64,
    next_seq: u64,
}

impl Writer {
    /// Starts a batch at the next sequence.
    pub fn batch(&mut self) -> io::Result<Batch<'_>> {
        fault::injected()?;
        let first_seq = self.next_seq;
        Ok(Batch {
            writer: self,
            buf: Vec::new(),
            first_seq,
            next_seq: first_seq,
        })
    }
}

impl Batch<'_> {
    /// Encodes a record at the next sequence of the batch.
    pub fn push(&mut self, version: u8, record_type: u8, job_id: u128, payload: &[u8]) {
        let frame = Frame {
            version,
            record_type,
            shard_id: self.writer.shard_id,
            seq: self.next_seq,
            job_id,
            payload,
        };
        frame.encode_into(&mut self.buf);
        self.next_seq += 1;
    }

    /// Writes the batch. A non-empty batch that would exceed the ceiling of the active segment first triggers a
    /// safety rotation (a batch larger than the ceiling is written alone in an empty segment). The sequences are
    /// assigned before the write: on an I/O failure, the WAL is considered failed and must no longer be used.
    pub fn commit(self) -> io::Result<()> {
        let Batch {
            writer: w,
            buf,
            first_seq,
            next_seq,
        } = self;
        if w.hard_bytes > 0 && next_seq > first_seq {
            w.rotate_if_over_hard(first_seq, buf.len() as u64)?;
        }
        w.next_seq = next_seq;
        #[cfg(feature = "levelc-fault")]
        {
            let (fs, ls) = (first_seq, next_seq - 1);
            let hit = levelc::hit(w.shard_id, levelc::Op::Append);
            if let Some((kind, phase)) = hit {
                levelc::record(
                    w.shard_id,
                    levelc::Ev::Fault {
                        op: levelc::Op::Append,
                        kind,
                        phase,
                    },
                );
                let written = match phase {
                    levelc::Phase::Before => 0,
                    levelc::Phase::Partial(n) => n.min(buf.len().saturating_sub(1)),
                    levelc::Phase::AfterFull => buf.len(),
                };
                if written > 0 {
                    w.file.write_all(&buf[..written])?;
                }
                levelc::record(
                    w.shard_id,
                    levelc::Ev::AppendRet {
                        first_seq: fs,
                        last_seq: ls,
                        bytes: buf.len(),
                        written,
                        ok: false,
                    },
                );
                return Err(levelc::error(kind));
            }
            let r = w.file.write_all(&buf);
            levelc::record(
                w.shard_id,
                levelc::Ev::AppendRet {
                    first_seq: fs,
                    last_seq: ls,
                    bytes: buf.len(),
                    written: if r.is_ok() { buf.len() } else { 0 },
                    ok: r.is_ok(),
                },
            );
            r?;
        }
        #[cfg(not(feature = "levelc-fault"))]
        w.file.write_all(&buf)?;
        w.segment_bytes += buf.len() as u64;
        w.unsynced = true;
        Ok(())
    }
}
