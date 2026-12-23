//! Table of finished jobs. Two implementations with an identical API, chosen at compile time:
//! standard `HashMap` (default) or dense open-addressing table (feature `dense-done`).

use crate::shard::{Done, Id};

/// Dense table instrumentation (zeros for `HashMap`, which does not expose it).
#[derive(Debug, Default, Clone, Copy)]
pub struct TableStats {
    pub rehashes: u64,
    pub rehash_max_us: u64,
    pub rehash_total_us: u64,
    pub max_probe: u32,
    pub shrinks: u64,
    pub shrink_max_us: u64,
}

#[cfg(feature = "dense-done")]
pub(crate) use dense::DoneTable;
#[cfg(not(feature = "dense-done"))]
pub(crate) use std_table::DoneTable;

#[cfg(not(feature = "dense-done"))]
mod std_table {
    use super::*;
    use std::collections::HashMap;

    #[derive(Default)]
    pub(crate) struct DoneTable(HashMap<Id, Done>);

    impl DoneTable {
        pub fn len(&self) -> usize {
            self.0.len()
        }
        pub fn capacity(&self) -> usize {
            self.0.capacity()
        }
        /// Bytes reserved by the table (hashbrown: one control byte per slot).
        pub fn table_bytes(&self) -> usize {
            self.0.capacity() * (std::mem::size_of::<(Id, Done)>() + 1)
        }
        pub fn get(&self, id: &Id) -> Option<&Done> {
            self.0.get(id)
        }
        pub fn contains_key(&self, id: &Id) -> bool {
            self.0.contains_key(id)
        }
        pub fn insert(&mut self, id: Id, d: Done) {
            self.0.insert(id, d);
        }
        pub fn remove(&mut self, id: &Id) -> Option<Done> {
            self.0.remove(id)
        }
        pub fn iter(&self) -> impl Iterator<Item = (Id, &Done)> {
            self.0.iter().map(|(k, v)| (*k, v))
        }
        /// `HashMap` shrinks at once. Same contract as the dense table: true if the table was shrunk; the next call
        /// returns false, which ends the shrink and signals it (`Shard::take_shrink_finished`).
        pub fn shrink_to(&mut self, n: usize) -> bool {
            let before = self.0.capacity();
            self.0.shrink_to(n);
            self.0.capacity() < before
        }
        pub fn stats(&self) -> TableStats {
            TableStats::default()
        }
    }
}

#[cfg(feature = "dense-done")]
mod dense {
    use super::*;

    /// Fill ceiling (3/4) and ×1.25 growth: fill between 60 and 75% (hashbrown: 44–87%, observed average ≈ 54%).
    const MAX_LOAD_NUM: usize = 3;
    const MAX_LOAD_DEN: usize = 4;
    const MIN_SLOTS: usize = 64;
    /// Independent sub-tables (feature `split-done`): a rehash only moves one sub-table, so the pause is divided accordingly.
    const PARTS: usize = if cfg!(feature = "split-done") { 64 } else { 1 };

    #[derive(Clone, Copy)]
    struct Slot {
        key: Id,
        val: Done,
    }

    const EMPTY: Slot = Slot {
        key: Id([0, 0]),
        val: Done::EMPTY,
    };

    #[derive(Default)]
    struct Part {
        slots: Vec<Slot>,
        len: usize,
    }

    /// Open addressing, linear probing, deletion by shifting (no tombstones).
    /// The null key marks a free slot: identifier 0 lives in `zero`.
    pub(crate) struct DoneTable {
        parts: Vec<Part>,
        zero: Option<Done>,
        stats: TableStats,
    }

    impl Default for DoneTable {
        fn default() -> Self {
            DoneTable {
                parts: (0..PARTS).map(|_| Part::default()).collect(),
                zero: None,
                stats: TableStats::default(),
            }
        }
    }

    fn is_zero(id: &Id) -> bool {
        id.0 == [0, 0]
    }

    fn hash(id: &Id) -> u64 {
        let mut h = id.0[0] ^ id.0[1].rotate_left(32);
        h = (h ^ (h >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        h = (h ^ (h >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        h ^ (h >> 31)
    }

    fn part_of(h: u64) -> usize {
        ((h as u128 * PARTS as u128) >> 64) as usize
    }

    /// Range reduction without modulo: monotonic in `h`, hence compatible with shifting on deletion.
    /// The hash is rotated so that the position is independent of the sub-table.
    fn home(h: u64, n: usize) -> usize {
        ((h.rotate_left(32) as u128 * n as u128) >> 64) as usize
    }

    impl Part {
        fn find(&self, id: &Id, h: u64) -> Option<usize> {
            let n = self.slots.len();
            if n == 0 {
                return None;
            }
            let mut i = home(h, n);
            loop {
                let s = &self.slots[i];
                if s.key == *id {
                    return Some(i);
                }
                if is_zero(&s.key) {
                    return None;
                }
                i += 1;
                if i == n {
                    i = 0;
                }
            }
        }

        fn place(&mut self, s: Slot, max_probe: &mut u32) {
            let n = self.slots.len();
            let mut i = home(hash(&s.key), n);
            let mut probe = 0u32;
            while !is_zero(&self.slots[i].key) {
                i += 1;
                probe += 1;
                if i == n {
                    i = 0;
                }
            }
            *max_probe = (*max_probe).max(probe);
            self.slots[i] = s;
        }

        /// Returns the duration in µs; the caller decides which statistic (growth or shrink) to attribute it to.
        fn rebuild(&mut self, n: usize, max_probe: &mut u32) -> u64 {
            let started = std::time::Instant::now();
            let old = std::mem::replace(&mut self.slots, vec![EMPTY; n]);
            for s in old.into_iter().filter(|s| !is_zero(&s.key)) {
                self.place(s, max_probe);
            }
            started.elapsed().as_micros() as u64
        }
    }

    impl DoneTable {
        pub fn len(&self) -> usize {
            self.parts.iter().map(|p| p.len).sum::<usize>() + self.zero.is_some() as usize
        }
        pub fn capacity(&self) -> usize {
            self.parts
                .iter()
                .map(|p| p.slots.len() * MAX_LOAD_NUM / MAX_LOAD_DEN)
                .sum()
        }
        pub fn table_bytes(&self) -> usize {
            self.parts
                .iter()
                .map(|p| p.slots.capacity() * std::mem::size_of::<Slot>())
                .sum()
        }
        pub fn stats(&self) -> TableStats {
            self.stats
        }

        pub fn get(&self, id: &Id) -> Option<&Done> {
            if is_zero(id) {
                return self.zero.as_ref();
            }
            let h = hash(id);
            let p = &self.parts[part_of(h)];
            p.find(id, h).map(|i| &p.slots[i].val)
        }

        pub fn contains_key(&self, id: &Id) -> bool {
            self.get(id).is_some()
        }

        pub fn insert(&mut self, id: Id, d: Done) {
            if is_zero(&id) {
                self.zero = Some(d);
                return;
            }
            let h = hash(&id);
            let p = &mut self.parts[part_of(h)];
            if let Some(i) = p.find(&id, h) {
                p.slots[i].val = d;
                return;
            }
            if (p.len + 1) * MAX_LOAD_DEN > p.slots.len() * MAX_LOAD_NUM {
                let n = (p.slots.len() + p.slots.len() / 4).max(MIN_SLOTS);
                let us = p.rebuild(n, &mut self.stats.max_probe);
                self.stats.rehashes += 1;
                self.stats.rehash_total_us += us;
                self.stats.rehash_max_us = self.stats.rehash_max_us.max(us);
            }
            p.place(Slot { key: id, val: d }, &mut self.stats.max_probe);
            p.len += 1;
        }

        pub fn remove(&mut self, id: &Id) -> Option<Done> {
            if is_zero(id) {
                return self.zero.take();
            }
            let h = hash(id);
            let p = &mut self.parts[part_of(h)];
            let mut i = p.find(id, h)?;
            let removed = p.slots[i].val;
            let n = p.slots.len();
            let mut j = i;
            loop {
                j += 1;
                if j == n {
                    j = 0;
                }
                if is_zero(&p.slots[j].key) {
                    break;
                }
                let k = home(hash(&p.slots[j].key), n);
                // The entry at `j` can fill `i` if its original position `k` is not in ]i, j] (circular).
                let movable = if i <= j {
                    k <= i || k > j
                } else {
                    k <= i && k > j
                };
                if movable {
                    p.slots[i] = p.slots[j];
                    i = j;
                }
            }
            p.slots[i] = EMPTY;
            p.len -= 1;
            Some(removed)
        }

        pub fn iter(&self) -> impl Iterator<Item = (Id, &Done)> {
            self.parts
                .iter()
                .flat_map(|p| p.slots.iter())
                .filter(|s| !is_zero(&s.key))
                .map(|s| (s.key, &s.val))
                .chain(self.zero.as_ref().map(|d| (Id([0, 0]), d)))
        }

        /// Shrinks each sub-table separately (only one per call, to bound the pause).
        /// Returns true if a sub-table was shrunk: others may remain.
        pub fn shrink_to(&mut self, n: usize) -> bool {
            let per = n / PARTS;
            let want = (per * MAX_LOAD_DEN / MAX_LOAD_NUM + 1).max(MIN_SLOTS);
            for p in &mut self.parts {
                if want < p.slots.len() && p.len < want * MAX_LOAD_NUM / MAX_LOAD_DEN {
                    let started = std::time::Instant::now();
                    p.rebuild(want, &mut self.stats.max_probe);
                    p.slots.shrink_to_fit();
                    let us = started.elapsed().as_micros() as u64;
                    self.stats.shrinks += 1;
                    self.stats.shrink_max_us = self.stats.shrink_max_us.max(us);
                    return true;
                }
            }
            false
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use std::collections::HashMap;

        fn d(n: u64) -> Done {
            Done {
                fencing_token: n,
                ..Done::EMPTY
            }
        }

        /// Comparison with `HashMap` on a pseudo-random sequence of insertions and deletions,
        /// with clustered keys to provoke long clusters and wraparounds.
        #[test]
        fn matches_std_hashmap_under_churn() {
            let mut t = DoneTable::default();
            let mut m: HashMap<Id, u64> = HashMap::new();
            let mut x = 12345u64;
            for step in 0..200_000u64 {
                x = x
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let k = Id([(x >> 33) % 3000, 0]);
                if (x >> 20) & 3 == 0 {
                    assert_eq!(t.remove(&k).map(|v| v.fencing_token), m.remove(&k));
                } else {
                    t.insert(k, d(step));
                    m.insert(k, step);
                }
                if step % 5000 == 0 {
                    assert_eq!(t.len(), m.len());
                    assert_eq!(t.iter().count(), m.len());
                }
            }
            for (k, v) in &m {
                assert_eq!(t.get(k).unwrap().fencing_token, *v);
            }
            assert_eq!(t.len(), m.len());
        }

        /// Fill at the threshold (3/4): every entry stays findable, including after clustered deletions.
        #[test]
        fn probe_invariant_near_max_load() {
            let mut t = DoneTable::default();
            let mut ids = Vec::new();
            let mut i = 1u64;
            while t.parts[0].slots.len() < 4096
                || t.parts[0].len < t.parts[0].slots.len() * 3 / 4 - 1
            {
                let k = Id([i.wrapping_mul(0x9E37_79B9_7F4A_7C15), 0]);
                t.insert(k, d(i));
                ids.push((k, i));
                i += 1;
            }
            for (n, (k, v)) in ids.iter().enumerate() {
                if n % 3 == 0 {
                    assert_eq!(t.remove(k).unwrap().fencing_token, *v);
                }
            }
            for (n, (k, v)) in ids.iter().enumerate() {
                assert_eq!(
                    t.get(k).map(|x| x.fencing_token),
                    (n % 3 != 0).then_some(*v)
                );
            }
        }

        /// Sub-tables stay balanced for sequential identifiers, with constant high bits or constant low bits.
        #[test]
        fn parts_are_balanced_for_structured_ids() {
            let gens: [fn(u64) -> Id; 4] = [
                |i| Id([i, 0]),
                |i| Id([i, 1]),
                |i| Id([i << 20, 7]),
                |i| Id([1 << 40, i]),
            ];
            for g in gens {
                let mut t = DoneTable::default();
                for i in 1..=200_000u64 {
                    t.insert(g(i), d(i));
                }
                let max = t.parts.iter().map(|p| p.len).max().unwrap();
                let mean = 200_000 / PARTS;
                assert!(max * 100 <= mean * 110, "max {max} mean {mean}");
            }
        }

        #[test]
        fn zero_id_and_shrink() {
            let mut t = DoneTable::default();
            t.insert(Id([0, 0]), d(7));
            for i in 1..10_000u64 {
                t.insert(Id([i, i]), d(i));
            }
            assert_eq!(t.get(&Id([0, 0])).unwrap().fencing_token, 7);
            for i in 1..10_000u64 {
                t.remove(&Id([i, i])).unwrap();
            }
            for _ in 0..=PARTS {
                t.shrink_to(0);
            }
            assert_eq!(t.len(), 1);
            assert!(t.parts.iter().all(|p| p.slots.len() <= 128));
            assert_eq!(t.remove(&Id([0, 0])).unwrap().fencing_token, 7);
            assert_eq!(t.len(), 0);
        }
    }
}

#[cfg(test)]
mod latency {
    use super::*;
    use std::time::Instant;

    fn d(n: u64) -> Done {
        Done {
            fencing_token: n,
            ..Done::EMPTY
        }
    }

    /// Run by hand: `cargo test --release -p solid-engine-core latency -- --ignored --nocapture`
    /// (with or without `--features dense-done`). Sliding window of 250,000 entries (one shard at 50k jobs/s, 5 s retention).
    #[test]
    #[ignore]
    fn insert_remove_latency_report() {
        const TOTAL: u64 = 2_000_000;
        const WINDOW: u64 = 250_000;
        let mut t = DoneTable::default();
        let mut ins = Vec::with_capacity(TOTAL as usize);
        let mut rem = Vec::with_capacity(TOTAL as usize);
        let key = |i: u64| Id([i.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1, i >> 7]);
        for i in 0..TOTAL {
            let s = Instant::now();
            t.insert(key(i), d(i));
            ins.push(s.elapsed().as_nanos() as u64);
            if i >= WINDOW {
                let s = Instant::now();
                assert!(t.remove(&key(i - WINDOW)).is_some());
                rem.push(s.elapsed().as_nanos() as u64);
            }
        }
        assert_eq!(t.len() as u64, WINDOW);
        let q = |v: &mut Vec<u64>, p: f64| {
            v.sort_unstable();
            v[((v.len() as f64 * p) as usize).min(v.len() - 1)]
        };
        for (name, v) in [("insert", &mut ins), ("remove", &mut rem)] {
            println!(
                "{name} ns: p50={} p99={} p99.9={} p99.99={} max={}",
                q(v, 0.5),
                q(v, 0.99),
                q(v, 0.999),
                q(v, 0.9999),
                v.last().unwrap()
            );
        }
        println!(
            "table_bytes={} capacity={} len={} stats={:?}",
            t.table_bytes(),
            t.capacity(),
            t.len(),
            t.stats()
        );
    }
}
