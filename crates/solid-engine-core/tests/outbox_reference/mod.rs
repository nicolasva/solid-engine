//! What the simulations of the outbox share: their random events, and their judge, which only reads the records of the journals.
use solid_engine_core::record::Record;
use std::collections::{HashMap, HashSet};

mod random;
pub use random::Random;

/// A job as the records of a journal say it, without any code of the engine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fate {
    Held,
    Live,
    Ended,
    Dead,
}

#[derive(Clone, Default)]
pub struct Reference {
    pub jobs: HashMap<u128, Fate>,
    pub pushes: HashMap<u128, usize>,
    /// Jobs of the direct clients, which can ask for any date.
    pub direct: HashSet<u128>,
}

impl Reference {
    pub fn apply(&mut self, record: &Record) {
        let id = record.job_id();
        if record.is_push() {
            *self.pushes.entry(id).or_default() += 1;
            self.direct.remove(&id);
        }
        if matches!(record, Record::Push { channel_id: 1, .. }) {
            self.direct.insert(id);
        }
        let fate = match record {
            Record::Push { scheduled_at, .. }
            | Record::PushExact { scheduled_at, .. }
            | Record::Retry { scheduled_at, .. }
                if *scheduled_at >= 1 << 63 && !self.direct.contains(&id) =>
            {
                Fate::Held
            }
            Record::Ack { .. } | Record::Cancel { .. } => Fate::Ended,
            Record::Dead { .. } => Fate::Dead,
            _ => Fate::Live,
        };
        self.jobs.insert(id, fate);
    }
}
