//! Retention of snapshot generations and of the WAL segments they make unnecessary. Pure selection: the caller
//! removes the files, in an order that keeps every retained generation recoverable.

use std::path::PathBuf;

/// C1 (two generations): bound of the retained history after the durable snapshot `seq` = the previous snapshot of
/// `snapshots` (sorted list), or `seq` if there is none. Snapshots after `seq` (published but unconfirmed) are never
/// taken into account.
pub fn two_generations_bound(seq: u64, snapshots: &[(u64, PathBuf)]) -> u64 {
    snapshots
        .iter()
        .map(|(s, _)| *s)
        .filter(|s| *s < seq)
        .max()
        .unwrap_or(seq)
}

/// Segments (sorted list) entirely covered by `bound`: segment i is covered iff `first(i+1) <= bound + 1`. Never the
/// last segment (active), never a segment holding a record `> bound`.
pub fn covered_segments(
    segments: &[(u64, PathBuf)],
    bound: u64,
) -> impl Iterator<Item = &(u64, PathBuf)> {
    segments
        .windows(2)
        .filter(move |pair| pair[1].0 <= bound + 1)
        .map(|pair| &pair[0])
}

/// Snapshots older than `bound`.
pub fn stale_snapshots(
    snapshots: &[(u64, PathBuf)],
    bound: u64,
) -> impl Iterator<Item = &(u64, PathBuf)> {
    snapshots.iter().filter(move |(s, _)| *s < bound)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn files(seqs: &[u64]) -> Vec<(u64, PathBuf)> {
        seqs.iter()
            .map(|s| (*s, PathBuf::from(format!("f-{s}"))))
            .collect()
    }

    fn seqs<'a>(it: impl Iterator<Item = &'a (u64, PathBuf)>) -> Vec<u64> {
        it.map(|(s, _)| *s).collect()
    }

    #[test]
    fn two_generations_keep_the_previous_snapshot_and_ignore_unconfirmed_ones() {
        assert_eq!(two_generations_bound(30, &files(&[10, 20, 30, 40])), 20);
        assert_eq!(
            two_generations_bound(30, &files(&[30, 40])),
            30,
            "no previous generation: the bound is the snapshot"
        );
        assert_eq!(two_generations_bound(30, &[]), 30);
    }

    #[test]
    fn a_segment_is_covered_only_when_its_successor_starts_at_most_one_past_the_bound() {
        let segments = files(&[1, 11, 21, 31]);
        assert_eq!(
            seqs(covered_segments(&segments, 20)),
            [1, 11],
            "segment 21 holds record 21 > 20"
        );
        assert_eq!(seqs(covered_segments(&segments, 19)), [1]);
        assert_eq!(
            seqs(covered_segments(&segments, 1000)),
            [1, 11, 21],
            "the last segment is never covered"
        );
        assert!(covered_segments(&files(&[1]), 1000).next().is_none());
    }

    #[test]
    fn only_snapshots_older_than_the_bound_are_stale() {
        assert_eq!(seqs(stale_snapshots(&files(&[10, 20, 30]), 20)), [10]);
        assert!(stale_snapshots(&files(&[20, 30]), 20).next().is_none());
    }
}
