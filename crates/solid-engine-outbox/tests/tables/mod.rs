//! The tables of a source, in memory, and what a database does with them for a relay. The simulation uses them. The tests of each real database give
//! the same orders to both, and compare every answer.

use solid_engine_outbox::source::{
    Batch, Change, Control, Date, Found, Known, Lost, Mark, Marked, Next, Old, Refusal, Row,
    RowState, SourceState,
};
use std::collections::BTreeMap;

#[derive(Clone, Debug)]
pub struct Line {
    /// `again` comes from the state.
    pub row: Row,
    pub state: RowState,
    pub mark: u64,
    /// 0: never.
    pub delivered: Date,
    pub refusal: Option<Refusal>,
    /// Another transaction has it for the moment, or only prevents its deletion.
    pub locked: bool,
    pub kept: bool,
}

#[derive(Clone)]
pub struct Tables {
    /// Of the server.
    pub date: Date,
    pub control: Control,
    pub lines: BTreeMap<u128, Line>,
}

/// A relay has to deliver these rows.
fn waits(state: RowState) -> bool {
    matches!(state, RowState::Pending | RowState::Again)
}

impl Tables {
    pub fn look(&self, ids: &[u128]) -> Found {
        let last = self.control.last_mark;
        let of_last = |l: &&Line| l.mark == last && last > 0;
        Found {
            control: self.control.clone(),
            last_rows: self.lines.values().filter(of_last).count() as u64,
            known: self.known(ids),
        }
    }

    fn known(&self, ids: &[u128]) -> Vec<Known> {
        let line = |id| self.lines.get(id);
        ids.iter()
            .filter_map(line)
            .map(|line| Known {
                id: line.row.id,
                state: line.state,
                mark: line.mark,
                run_at: line.row.run_at,
            })
            .collect()
    }

    pub fn read(&self, next: &Next) -> Batch {
        let place = |l: &&Line| (l.row.run_at, l.row.id);
        let asked =
            |l: &&Line| waits(l.state) && place(l) > next.after && l.row.run_at <= next.until;
        let mut lines: Vec<&Line> = self.lines.values().filter(asked).collect();
        lines.sort_by_key(place);
        let (mut rows, mut bytes) = (Vec::new(), 0);
        for line in lines.iter().take(next.rows) {
            let mut row = line.row.clone();
            row.again = line.state == RowState::Again;
            row.payload = row.payload.filter(|p| p.len() <= next.payload);
            bytes += row.payload.as_ref().map_or(0, Vec::len);
            if bytes > next.bytes && !rows.is_empty() {
                break;
            }
            rows.push(row);
        }
        Batch {
            link: self.control.link,
            known: self.known(&next.known),
            end: rows.len() < next.rows && rows.len() == lines.len(),
            rows,
        }
    }

    pub fn mark(&mut self, mark: &Mark<'_>) -> Option<Marked> {
        let control = &mut self.control;
        let owned = control.state == SourceState::Attached && control.engine == mark.engine;
        if !owned || control.link != mark.expected {
            return None;
        }
        // The jobs up to this mark have ended, and not by a death.
        let finished = control.finished;
        control.link = mark.link;
        control.marks += 1;
        control.finished = control.finished.max(mark.finished);
        let marks = control.marks;

        let (mut delivered, mut blocked, mut told) = (Vec::new(), Vec::new(), Vec::new());
        for id in mark.held {
            let line = self.lines.get_mut(id).filter(|l| !l.locked);
            if let Some(line) = line.filter(|l| waits(l.state)) {
                (line.state, line.mark) = (RowState::Delivered, marks);
                line.delivered = self.date;
                delivered.push((*id, line.row.run_at));
            }
        }
        for (id, refusal) in mark.refused {
            if let Some(line) = self.lines.get_mut(id).filter(|l| !l.locked) {
                blocked.push(*id);
                if waits(line.state) {
                    (line.state, line.refusal) = (RowState::Blocked, Some(*refusal));
                }
            }
        }
        for id in mark.dead {
            match self.lines.get_mut(id) {
                Some(line) if line.locked || line.state == RowState::Pending => continue,
                Some(line) if line.state == RowState::Delivered && line.mark > finished => {
                    line.state = RowState::Dead;
                }
                _ => {}
            }
            told.push(*id);
        }
        if !delivered.is_empty() {
            (control.last_mark, control.last_count) = (marks, delivered.len() as u64);
        }
        Some(Marked {
            marks,
            delivered,
            blocked,
            told,
        })
    }

    /// The delivered rows whose jobs have ended, in the order of their marks.
    pub fn ended(&self, old: &Old) -> Vec<&Line> {
        let control = &self.control;
        let last = control.finished.min(control.last_mark.saturating_sub(1));
        let ended =
            |l: &&Line| l.state == RowState::Delivered && (old.from..=last).contains(&l.mark);
        let lines = self.lines.values().filter(ended);
        let mut lines: Vec<&Line> = lines.filter(|_| control.link == old.link).collect();
        lines.sort_by_key(|l| l.mark);
        lines
    }

    pub fn clean(&mut self, old: &Old) -> (u64, bool) {
        let mut lines = self.ended(old);
        lines.truncate(old.rows);
        let since = self.date - old.keep.as_micros() as Date;
        let is_old = |l: &Line| l.delivered > 0 && l.delivered < since;
        let goes = |l: &&&Line| is_old(l) && !l.locked && !l.kept;
        let gone: Vec<u128> = lines.iter().filter(goes).map(|l| l.row.id).collect();
        let first = lines.iter().find(|l| !gone.contains(&l.row.id));
        let next = first.or(lines.last()).map_or(old.from, |l| l.mark);
        let more = lines.len() == old.rows && !gone.is_empty();
        gone.iter().for_each(|id| drop(self.lines.remove(id)));
        (next, more)
    }

    /// Rows that `Change::lost` describes.
    pub fn lost(&self, change: &Change) -> Vec<u128> {
        let Lost {
            waiting,
            above,
            between: (first, last),
        } = change.lost;
        let is_lost = |l: &Line| match l.state {
            RowState::Delivered => l.mark > above || (first..=last).contains(&l.mark),
            RowState::Pending | RowState::Again | RowState::Blocked => waiting,
            _ => false,
        };
        let lines = self.lines.iter();
        let lost = lines.filter(|(id, l)| !change.jobs.contains(id) && is_lost(l));
        lost.map(|(id, _)| *id).collect()
    }

    /// `found`: link that the command has read.
    pub fn change(&mut self, found: u128, change: &Change) -> Result<(), String> {
        if self.control.link != found || self.control.engine != change.former {
            return Err("its link has changed".into());
        }
        let mut uncertain = self.lost(change);
        uncertain.extend(&change.uncertain);
        for id in uncertain {
            if let Some(line) = self.lines.get_mut(&id) {
                line.state = RowState::Uncertain;
            }
        }
        let mut delivered = 0;
        for id in &change.delivered {
            if let Some(line) = self.lines.get_mut(id) {
                (line.state, line.mark) = (RowState::Delivered, change.marks);
                line.delivered = self.date;
                delivered += 1;
            }
        }
        self.control = Control {
            source: self.control.source,
            state: SourceState::Attached,
            engine: change.engine,
            link: change.link,
            marks: change.marks,
            last_mark: change.marks,
            last_count: delivered,
            finished: self.control.finished,
        };
        Ok(())
    }
}
