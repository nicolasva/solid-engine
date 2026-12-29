//! The tables of a source, in memory, and what a database does with them for a relay. The simulation uses them. The tests of each real database give
//! the same orders to both, and compare every answer.

use solid_engine_outbox::source::{
    Batch, Control, Found, Known, Mark, Marked, Next, Refusal, Row, RowState, SourceState,
};
use std::collections::BTreeMap;

#[derive(Clone, Debug)]
pub struct Line {
    pub row: Row,
    pub state: RowState,
    pub mark: u64,
    pub refusal: Option<Refusal>,
    /// Another transaction has it for the moment.
    pub locked: bool,
}

#[derive(Clone)]
pub struct Tables {
    pub control: Control,
    pub lines: BTreeMap<u128, Line>,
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
        let waits = |l: &&Line| {
            l.state == RowState::Pending && place(l) > next.after && l.row.run_at <= next.until
        };
        let mut lines: Vec<&Line> = self.lines.values().filter(waits).collect();
        lines.sort_by_key(place);
        let (mut rows, mut bytes) = (Vec::new(), 0);
        for line in lines.iter().take(next.rows) {
            let mut row = line.row.clone();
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
        control.link = mark.link;
        control.marks += 1;
        control.finished = control.finished.max(mark.finished);
        let marks = control.marks;

        let (mut delivered, mut blocked, mut told) = (Vec::new(), Vec::new(), Vec::new());
        for id in mark.held {
            let line = self.lines.get_mut(id).filter(|l| !l.locked);
            if let Some(line) = line.filter(|l| l.state == RowState::Pending) {
                (line.state, line.mark) = (RowState::Delivered, marks);
                delivered.push((*id, line.row.run_at));
            }
        }
        for (id, refusal) in mark.refused {
            if let Some(line) = self.lines.get_mut(id).filter(|l| !l.locked) {
                blocked.push(*id);
                if line.state == RowState::Pending {
                    (line.state, line.refusal) = (RowState::Blocked, Some(*refusal));
                }
            }
        }
        for id in mark.dead {
            match self.lines.get_mut(id) {
                Some(line) if line.locked || line.state == RowState::Pending => continue,
                Some(line) if line.state == RowState::Delivered => line.state = RowState::Dead,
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
}
