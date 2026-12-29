//! After a change of the jobs of a stopped engine, a command writes in the file of the source which sequences the disk has: the records of this change
//! must really be there. The events of the journals are global: this test is alone in its process.
mod outbox_common;

use outbox_common::{ask, Site, ORDERS, SHARDS};
use solid_engine_core::outbox::{Admission, Intent};
use solid_engine_storage::levelc::{self, Ev};
use solid_engine_storage::outbox::{Edit, Stopped};
use std::sync::Arc;

#[test]
fn the_changes_of_a_command_are_synchronized() {
    let site = Site::attached("edits");
    let engine = site.start(|_| {});
    let of = |shard| (1u128..).find(|id| engine.place(ORDERS, b"", *id).0 == shard);
    let edits = [0, 1].map(|shard| (shard, of(shard).unwrap(), Edit::Hold));
    for (shard, id, _) in edits {
        let row = Intent {
            batch: engine.sources()[0].source.next_batch(),
            job_id: id,
            channel: ORDERS,
            partition: None,
            priority: 0,
            max_attempts: 1,
            payload: vec![],
            again: false,
        };
        let held = ask(&engine, shard, move |s, now| s.admit_held(row, now));
        assert_eq!(held, Ok(Admission::Held));
    }
    engine.shutdown();

    let mut stopped = Stopped::open(&site.0, &Arc::new(site.config())).unwrap();
    levelc::record_only();
    let ends = stopped.edit(&edits).unwrap();
    let events = levelc::events();
    levelc::reset();
    assert_eq!(ends.len(), SHARDS);
    for (shard, end) in ends.into_iter().enumerate() {
        let of_shard = events.iter().filter(|e| e.shard as usize == shard);
        let [.., written, _, synchronized] = &of_shard.map(|e| &e.ev).collect::<Vec<_>>()[..]
        else {
            panic!("{events:?}");
        };
        assert!(
            matches!(written, Ev::AppendRet { last_seq, ok: true, .. } if *last_seq == end),
            "{end}: {events:?}"
        );
        let expected = Ev::SyncRet {
            upto: end,
            performed: true,
            ok: true,
        };
        assert_eq!(*synchronized, &expected, "{events:?}");
    }
}
