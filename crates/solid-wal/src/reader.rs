//! Segment reading. Q-C10: a truncated segment header, an incomplete record header or record, an implausible length or
//! a wrong checksum ends the reading with an explicit error, and the segment stays intact byte for byte. The only end that is not
//! doubtful is the record that the process was writing when it ended ([`unfinished_record`]). S4-B3: structural classification of
//! the segments made unnecessary by a snapshot.

use crate::checksum::{self, CRC_LEN};
use crate::record::{self, Frame, HEADER_LEN};
use crate::segment::MAGIC;
use std::fmt;
use std::fs::File;
use std::path::{Path, PathBuf};

/// Structural anomaly of a segment (the caller prefixes the segment name). Offsets are relative to the start of the
/// segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SegmentError {
    /// Shorter than the header: a segment created then interrupted and a segment used then truncated are
    /// indistinguishable.
    TruncatedHeader {
        len: usize,
    },
    BadHeader,
    IncompleteRecordHeader {
        offset: usize,
        len: usize,
    },
    ImplausibleLength {
        offset: usize,
        len: usize,
    },
    IncompleteRecord {
        offset: usize,
        need: usize,
        have: usize,
    },
    ChecksumMismatch {
        offset: usize,
    },
}

impl fmt::Display for SegmentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::TruncatedHeader { len } => write!(
                f,
                "truncated segment header ({len} bytes), repair not proven safe"
            ),
            Self::BadHeader => f.write_str("bad segment header"),
            Self::IncompleteRecordHeader { offset, len } => {
                write!(f, "incomplete record header at offset {offset} ({len} bytes), repair not proven safe")
            }
            Self::ImplausibleLength { offset, len } => {
                write!(f, "implausible record length {len} at offset {offset}")
            }
            Self::IncompleteRecord { offset, need, have } => {
                write!(f, "incomplete record at offset {offset} (need {need}, have {have}), repair not proven safe")
            }
            Self::ChecksumMismatch { offset } => write!(f, "checksum mismatch at offset {offset}"),
        }
    }
}

impl std::error::Error for SegmentError {}

/// Strict reading of the records of segment `data`, in order. The header is checked here; each record is checked
/// (length at most `max_payload`, completeness, checksum) when it is reached, and the first anomaly ends the
/// iteration.
pub fn frames(data: &[u8], max_payload: usize) -> Result<Frames<'_>, SegmentError> {
    if data.len() < MAGIC.len() {
        return Err(SegmentError::TruncatedHeader { len: data.len() });
    }
    if &data[..MAGIC.len()] != MAGIC {
        return Err(SegmentError::BadHeader);
    }
    Ok(Frames {
        data,
        offset: MAGIC.len(),
        max_payload,
        failed: false,
    })
}

/// Iterator returned by [`frames`].
pub struct Frames<'a> {
    data: &'a [u8],
    offset: usize,
    max_payload: usize,
    failed: bool,
}

impl<'a> Iterator for Frames<'a> {
    type Item = Result<Frame<'a>, SegmentError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed || self.offset >= self.data.len() {
            return None;
        }
        match frame_at(self.data, self.offset, self.max_payload) {
            Ok((frame, total)) => {
                self.offset += total;
                Some(Ok(frame))
            }
            Err(e) => {
                self.failed = true;
                Some(Err(e))
            }
        }
    }
}

/// Record starting at `offset` and its total length.
fn frame_at(
    data: &[u8],
    offset: usize,
    max_payload: usize,
) -> Result<(Frame<'_>, usize), SegmentError> {
    let rest = &data[offset..];
    if rest.len() < HEADER_LEN {
        return Err(SegmentError::IncompleteRecordHeader {
            offset,
            len: rest.len(),
        });
    }
    let len = record::payload_len(rest);
    if len > max_payload {
        return Err(SegmentError::ImplausibleLength { offset, len });
    }
    let total = HEADER_LEN + len + CRC_LEN;
    if rest.len() < total {
        return Err(SegmentError::IncompleteRecord {
            offset,
            need: total,
            have: rest.len(),
        });
    }
    if !checksum::verify(&rest[..total]) {
        return Err(SegmentError::ChecksumMismatch { offset });
    }
    Ok((Frame::decode(rest, len), total))
}

/// Smallest page of the supported systems. They end the `write` of a process that receives a fatal signal between two pages, never inside
/// one. macOS can also let the file go on after the last byte that was copied, with pages of zeros: this end stays doubtful, because pages lost
/// by a disk look the same.
const PAGE: usize = 4096;

/// Record that the process was writing when it ended, at the end of the last segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnfinishedRecord {
    /// End of the complete records.
    pub offset: usize,
    pub seq: u64,
}

/// Recognizes the record that an interrupted `write` leaves at the end of the last segment, whose first record is `first_seq`. This
/// record was never synchronized, so never confirmed in `strict`, and its content is lost in every mode. `None` as soon as the bytes can be
/// anything else: the file does not end between two pages, a record before it is damaged, the bytes present are not the beginning of the
/// header of the next record, or this record is complete and only its length is damaged.
pub fn unfinished_record(
    data: &[u8],
    first_seq: u64,
    version: u8,
    shard_id: u16,
    max_payload: usize,
) -> Option<UnfinishedRecord> {
    if !data.len().is_multiple_of(PAGE) {
        return None;
    }
    let mut seq = first_seq;
    let mut records = frames(data, max_payload).ok()?;
    let offset = loop {
        match records.next()? {
            Ok(frame) => seq = frame.seq.checked_add(1)?,
            Err(
                SegmentError::IncompleteRecordHeader { offset, .. }
                | SegmentError::IncompleteRecord { offset, .. },
            ) => break offset,
            Err(_) => return None,
        }
    };
    let rest = &data[offset..];
    let begins = |bytes: &[u8], seq| record::begins_header(bytes, version, shard_id, seq);
    // With its real length, a complete record is followed by the end of the file or by the next header.
    let shortest = HEADER_LEN + CRC_LEN;
    let complete = (shortest..=rest.len()).any(|end| {
        begins(&rest[end..], seq.wrapping_add(1))
            && checksum::verify_with_length(&rest[..end], end - shortest)
    });
    (begins(rest, seq) && !complete).then_some(UnfinishedRecord { offset, seq })
}

/// Class of a WAL segment for the selected snapshot generation (S4-B3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegClass {
    /// Upper bound proven `<= snapshot_seq`: no record needed; not read.
    Skippable,
    /// May contain records `> snapshot_seq`: strict validation.
    Required,
    /// Bound not proven (inconsistent name or structure): strict validation.
    Unknown,
}

/// Structural walk of a segment (lengths and sequences, no CRC or decoding): `(first, last)` seq.
/// `None` at the slightest doubt: magic, shard, length out of bounds, non-consecutive sequences, truncated record, empty segment.
pub fn walk_segment_bounds(data: &[u8], shard_id: u16, max_payload: usize) -> Option<(u64, u64)> {
    if data.len() < MAGIC.len() || &data[..MAGIC.len()] != MAGIC {
        return None;
    }
    let (mut off, mut first, mut prev) = (MAGIC.len(), None::<u64>, 0u64);
    while off < data.len() {
        let hdr = data.get(off..off.checked_add(HEADER_LEN)?)?;
        let len = record::payload_len(hdr);
        if len > max_payload || record::shard_of(hdr) != shard_id {
            return None;
        }
        let seq = record::seq_of(hdr);
        match first {
            None => first = Some(seq),
            Some(_) if prev.checked_add(1) != Some(seq) => return None,
            _ => {}
        }
        prev = seq;
        off = off.checked_add(HEADER_LEN + len + CRC_LEN)?;
        if off > data.len() {
            return None;
        }
    }
    first.map(|f| (f, prev))
}

/// Seq of a segment's first record, read from its header alone.
fn segment_first_record_seq(path: &Path, shard_id: u16) -> Option<u64> {
    use std::io::Read;
    let mut buf = [0u8; MAGIC.len() + HEADER_LEN];
    File::open(path).ok()?.read_exact(&mut buf).ok()?;
    let hdr = &buf[MAGIC.len()..];
    if &buf[..MAGIC.len()] != MAGIC || record::shard_of(hdr) != shard_id {
        return None;
    }
    Some(record::seq_of(hdr))
}

/// Class of segment `i` of `segments` (sorted list, content `data`). A segment is `Skippable` only if its upper
/// bound (`first(successor) - 1`) is demonstrated by the rotation AND by the content: first record of the segment and
/// of the successor match their names, structural walk exactly `first ..= first(successor) - 1`. The last segment is
/// never ignored. Any uncertainty: `Unknown`.
pub fn classify_segment(
    segments: &[(u64, PathBuf)],
    i: usize,
    data: &[u8],
    snapshot_seq: u64,
    shard_id: u16,
    max_payload: usize,
) -> SegClass {
    let Some((succ_first, succ_path)) = segments.get(i + 1) else {
        return SegClass::Required;
    };
    let Some(bound) = succ_first.checked_sub(1) else {
        return SegClass::Unknown;
    };
    if bound > snapshot_seq {
        return SegClass::Required;
    }
    let first = segments[i].0;
    let proven = walk_segment_bounds(data, shard_id, max_payload) == Some((first, bound))
        && segment_first_record_seq(&segments[i].1, shard_id) == Some(first)
        && segment_first_record_seq(succ_path, shard_id) == Some(*succ_first);
    if proven {
        SegClass::Skippable
    } else {
        SegClass::Unknown
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::segment;
    use crate::writer::Writer;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(tag: &str) -> Self {
            let p = std::env::temp_dir().join(format!("solid-wal-{tag}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&p);
            std::fs::create_dir_all(&p).unwrap();
            Self(p)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// Segment of shard 3 holding seq 1 (`hello`, job 42) then seq 2 (empty payload, job 43), written by a batch.
    fn written_segment(tag: &str) -> Vec<u8> {
        let t = TempDir::new(tag);
        let file = segment::create(&t.0, 1, None).unwrap();
        let mut w = Writer::new(&t.0, 3, file, 1, MAGIC.len() as u64, 1);
        let mut batch = w.batch().unwrap();
        batch.push(1, 7, 42, b"hello");
        batch.push(1, 8, 43, b"");
        batch.commit().unwrap();
        w.sync().unwrap();
        assert_eq!(w.last_seq(), 2);
        let data = std::fs::read(t.0.join(segment::name(1))).unwrap();
        assert_eq!(data.len() as u64, w.active_segment_bytes());
        data
    }

    #[test]
    fn a_committed_batch_reads_back_in_order() {
        let data = written_segment("roundtrip");
        let frames: Vec<Frame> = frames(&data, 64)
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let frame = |seq, record_type, job_id, payload| Frame {
            version: 1,
            record_type,
            shard_id: 3,
            seq,
            job_id,
            payload,
        };
        assert_eq!(
            frames,
            [frame(1, 7, 42, &b"hello"[..]), frame(2, 8, 43, &b""[..])]
        );
        assert_eq!(walk_segment_bounds(&data, 3, 64), Some((1, 2)));
        assert_eq!(walk_segment_bounds(&data, 4, 64), None, "other shard");
    }

    /// Segment of shard 3 with one record per payload length, and the offset of each record.
    fn segment_of(tag: &str, payloads: &[usize]) -> (Vec<u8>, Vec<usize>) {
        let t = TempDir::new(tag);
        let file = segment::create(&t.0, 1, None).unwrap();
        let mut w = Writer::new(&t.0, 3, file, 1, MAGIC.len() as u64, 1);
        let mut batch = w.batch().unwrap();
        let mut offsets = vec![MAGIC.len()];
        for (i, len) in payloads.iter().enumerate() {
            batch.push(1, 7, i as u128, &vec![i as u8 + 1; *len]);
            offsets.push(offsets[i] + HEADER_LEN + len + CRC_LEN);
        }
        batch.commit().unwrap();
        (std::fs::read(t.0.join(segment::name(1))).unwrap(), offsets)
    }

    fn unfinished(data: &[u8]) -> Option<(usize, u64)> {
        unfinished_record(data, 1, 1, 3, 1 << 20).map(|r| (r.offset, r.seq))
    }

    #[test]
    fn a_record_cut_between_two_pages_is_unfinished() {
        let (data, at) = segment_of("cut", &[3000, 3000, 9000]);
        let found: Vec<_> = (0..=data.len())
            .filter_map(|len| Some((len, unfinished(&data[..len])?)))
            .collect();
        assert_eq!(
            found,
            [(4096, (at[1], 2)), (8192, (at[2], 3)), (12288, (at[2], 3))]
        );
        // Cut inside its header: only the bytes present are compared.
        for left in 1..HEADER_LEN {
            let (data, at) = segment_of("header", &[4096 - left - 44, 100]);
            assert_eq!(at[1], 4096 - left);
            assert_eq!(unfinished(&data[..4096]), Some((at[1], 2)), "{left} bytes");
        }
    }

    #[test]
    fn a_doubtful_end_is_never_an_unfinished_record() {
        let (data, at) = segment_of("doubt", &[3000, 9000]);
        let cut = &data[..8192];
        assert_eq!(unfinished(cut), Some((at[1], 2)));
        let damaged = |at: usize| {
            let mut other = cut.to_vec();
            other[at] ^= 1;
            unfinished(&other)
        };
        assert_eq!(damaged(at[0] + HEADER_LEN), None, "record before it");
        for field in [4, 6, 7, 8, 15] {
            assert_eq!(damaged(at[1] + field), None, "header byte {field}");
        }

        // Complete records whose length alone is damaged, in a file that ends between two pages: the last one, then one before it.
        for payloads in [&[3000, 5112][..], &[3000, 2000, 3076]] {
            let (mut data, at) = segment_of("length", payloads);
            assert_eq!(data.len(), 8192);
            assert_eq!(unfinished(&data), None, "nothing is missing");
            data[at[1] + 1] ^= 0x40;
            let refusal = frames(&data, 1 << 20).unwrap().find_map(Result::err);
            assert!(
                matches!(refusal, Some(SegmentError::IncompleteRecord { offset, .. }) if offset == at[1])
            );
            assert_eq!(unfinished(&data), None, "complete record");
        }
    }

    #[test]
    fn the_first_anomaly_ends_the_reading_with_its_offset() {
        let data = written_segment("anomalies");
        let second = MAGIC.len() + HEADER_LEN + 5 + CRC_LEN;
        let first_error = |data: &[u8], max_payload| {
            let mut it = frames(data, max_payload)?;
            let err = it.find_map(Result::err);
            assert!(it.next().is_none(), "no record after an anomaly");
            Ok::<_, SegmentError>(err)
        };
        let message = |e: SegmentError| e.to_string();

        assert_eq!(
            frames(&data[..5], 64).err().map(message).unwrap(),
            "truncated segment header (5 bytes), repair not proven safe"
        );
        let mut bad = data.clone();
        bad[0] ^= 1;
        assert_eq!(
            frames(&bad, 64).err().map(message).unwrap(),
            "bad segment header"
        );

        let mut bad = data.clone();
        bad[MAGIC.len() + HEADER_LEN] ^= 1;
        assert_eq!(
            first_error(&bad, 64).unwrap().map(message).unwrap(),
            "checksum mismatch at offset 8"
        );
        assert_eq!(
            first_error(&data, 4).unwrap().map(message).unwrap(),
            "implausible record length 5 at offset 8"
        );
        assert_eq!(
            first_error(&data[..data.len() - 1], 64)
                .unwrap()
                .map(message)
                .unwrap(),
            format!(
                "incomplete record at offset {second} (need 36, have 35), repair not proven safe"
            )
        );
        assert_eq!(
            first_error(&data[..second + 10], 64)
                .unwrap()
                .map(message)
                .unwrap(),
            format!(
                "incomplete record header at offset {second} (10 bytes), repair not proven safe"
            )
        );
        assert_eq!(first_error(&data, 64).unwrap(), None);
    }
}
