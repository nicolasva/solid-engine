//! C2.5-c4: witnesses of the output carrier (classic path). Reader = `Cursor` (EOF after the requests), writer = stub that
//! Witnesses requiring exact counters are in `tests/c25c_carrier_classic.rs` (dedicated process: counters are
//! global). Here: unit invariants of the carrier (a stray abandon from another test may cause a failure, never a false success).
use super::*;

/// Double closure impossible: `into_frame` consumes the carrier; only a carrier destroyed without closure is counted, once.
#[test]
fn c4_carrier_is_closed_once() {
    let before = OUT_ABANDONED_QUEUED.load(Ordering::SeqCst);
    let c = OutCarrier(Some(OutMsg::Frame(Response::Pong.to_frame(0, 1))));
    let _f = c.into_parts();
    assert_eq!(
        OUT_ABANDONED_QUEUED.load(Ordering::SeqCst),
        before,
        "clôturé : pas d'abandon"
    );
    drop(OutCarrier(Some(OutMsg::Frame(
        Response::Pong.to_frame(0, 2),
    ))));
    assert_eq!(
        OUT_ABANDONED_QUEUED.load(Ordering::SeqCst),
        before + 1,
        "détruit sans clôture : un abandon"
    );
}

/// Pending frame (`Carry`): abandoned once if the writer terminates before writing it; a resumed frame is not counted.
#[test]
fn c4_carry_abandon_is_recorded_once() {
    let before = OUT_ABANDONED_QUEUED.load(Ordering::SeqCst);
    let mut c = Carry(Some((Response::Pong.to_frame(0, 1), 0)));
    let _taken = c.0.take();
    drop(c);
    assert_eq!(
        OUT_ABANDONED_QUEUED.load(Ordering::SeqCst),
        before,
        "reprise : pas d'abandon"
    );
    drop(Carry(Some((Response::Pong.to_frame(0, 2), 0))));
    assert_eq!(OUT_ABANDONED_QUEUED.load(Ordering::SeqCst), before + 1);
}

/// D498: sizes (bytes). The carrier adds no field: `Option<OutMsg>` uses the enum niche.
#[test]
fn c4_sizes() {
    println!(
        "C4-SIZES EngineError={} CancelGate={} Out={} OutMsg={} OutCarrier={} Carry={} Frame={}",
        std::mem::size_of::<EngineError>(),
        std::mem::size_of::<crate::engine::CancelGate>(),
        std::mem::size_of::<Out>(),
        std::mem::size_of::<OutMsg>(),
        std::mem::size_of::<OutCarrier>(),
        std::mem::size_of::<Carry>(),
        std::mem::size_of::<Frame>()
    );
    assert_eq!(
        std::mem::size_of::<OutCarrier>(),
        std::mem::size_of::<OutMsg>(),
        "le porteur ne grossit pas le message"
    );
}

/// Deterministic D521: channel closed (receiver destroyed) -> `push` fails, the carrier is abandoned exactly once, the depth
/// is refunded; channel open -> the carrier arrives intact and can be closed only once. No abandon on the nominal path.
#[test]
fn c4_push_on_closed_channel_disposes_carrier_once_and_restores_depth() {
    use std::sync::atomic::AtomicUsize;
    let queue = Arc::new(OutQueue {
        depth: AtomicUsize::new(0),
        bytes: AtomicUsize::new(0),
        byte_limit: usize::MAX,
        closed: std::sync::atomic::AtomicBool::new(false),
        limit: 8,
        mu: Mutex::new(()),
        cv: Condvar::new(),
        need: Default::default(),
        stats: Default::default(),
    });
    let (tx, rx) = std::sync::mpsc::channel::<OutCarrier>();
    let out = Out(tx, queue.clone());
    let before = OUT_ABANDONED_QUEUED.load(Ordering::SeqCst);
    assert!(out.send(Response::Pong.to_frame(0, 1)).is_ok());
    assert_eq!(
        OUT_ABANDONED_QUEUED.load(Ordering::SeqCst),
        before,
        "transfert nominal : pas d'abandon"
    );
    assert_eq!(queue.depth.load(Ordering::SeqCst), 1);
    let c = rx.recv().unwrap();
    let _f = c.into_parts();
    drop(rx);
    assert!(out.send(Response::Pong.to_frame(0, 2)).is_err());
    assert_eq!(
        OUT_ABANDONED_QUEUED.load(Ordering::SeqCst),
        before + 1,
        "canal fermé : une disposition d'abandon"
    );
    assert_eq!(
        queue.depth.load(Ordering::SeqCst),
        1,
        "profondeur restituée pour l'envoi refusé"
    );
    // same dispositions for carriers still queued when the receiver is destroyed
    let (tx, rx) = std::sync::mpsc::channel::<OutCarrier>();
    let out = Out(tx, queue.clone());
    for i in 0..3 {
        out.send(Response::Pong.to_frame(0, 10 + i)).unwrap();
    }
    drop(rx);
    assert_eq!(
        OUT_ABANDONED_QUEUED.load(Ordering::SeqCst),
        before + 4,
        "3 porteurs en file détruits avec le canal : 3 abandons"
    );
}
