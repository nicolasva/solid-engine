//! C2.5-c4 : témoins du porteur de sortie (chemin classique). Lecteur = `Cursor` (EOF après les requêtes), écrivain = doublure qui
//! Les témoins qui exigent des compteurs exacts sont dans `tests/c25c_carrier_classic.rs` (processus dédié : les compteurs sont
//! globaux). Ici : invariants unitaires du porteur (un abandon parasite d'un autre test peut faire échouer, jamais réussir à tort).
use super::*;

/// Double clôture impossible : `into_frame` consomme le porteur ; seul un porteur détruit sans clôture est compté, une fois.
#[test]
fn c4_carrier_is_closed_once() {
    let before = OUT_ABANDONED_QUEUED.load(Ordering::SeqCst);
    let c = OutCarrier(Some(OutMsg::Frame(Response::Pong.to_frame(0, 1))));
    let _f = c.into_frame();
    assert_eq!(OUT_ABANDONED_QUEUED.load(Ordering::SeqCst), before, "clôturé : pas d'abandon");
    drop(OutCarrier(Some(OutMsg::Frame(Response::Pong.to_frame(0, 2)))));
    assert_eq!(OUT_ABANDONED_QUEUED.load(Ordering::SeqCst), before + 1, "détruit sans clôture : un abandon");
}

/// Trame en attente (`Carry`) : abandonnée une fois si le writer se termine avant de l'écrire ; une trame reprise n'est pas comptée.
#[test]
fn c4_carry_abandon_is_recorded_once() {
    let before = OUT_ABANDONED_QUEUED.load(Ordering::SeqCst);
    let mut c = Carry(Some(Response::Pong.to_frame(0, 1)));
    let _taken = c.0.take();
    drop(c);
    assert_eq!(OUT_ABANDONED_QUEUED.load(Ordering::SeqCst), before, "reprise : pas d'abandon");
    drop(Carry(Some(Response::Pong.to_frame(0, 2))));
    assert_eq!(OUT_ABANDONED_QUEUED.load(Ordering::SeqCst), before + 1);
}

/// D498 : tailles (octets). Le porteur n'ajoute pas de champ : `Option<OutMsg>` utilise la niche de l'énumération.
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
    assert_eq!(std::mem::size_of::<OutCarrier>(), std::mem::size_of::<OutMsg>(), "le porteur ne grossit pas le message");
}
