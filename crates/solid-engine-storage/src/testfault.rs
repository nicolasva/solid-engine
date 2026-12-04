//! Points de panne déterministes (tests unitaires uniquement) : `fault("point")` renvoie une erreur E/S injectée si le thread courant l'a armée.
//! Hors `cfg(test)` : no-op sans coût. Une injection de faute n'est pas une qualification du stockage physique.

use std::fs::File;
use std::io;

#[cfg(test)]
thread_local! {
    static ARMED: std::cell::RefCell<Option<&'static str>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn arm(point: Option<&'static str>) {
    ARMED.with(|a| *a.borrow_mut() = point);
}

#[cfg(test)]
pub(crate) fn armed(point: &str) -> bool {
    ARMED.with(|a| a.borrow().is_some_and(|p| p == point))
}

#[cfg(test)]
pub(crate) fn fault(point: &str) -> io::Result<()> {
    if armed(point) {
        return Err(io::Error::other(format!("injected fault at {point}")));
    }
    Ok(())
}

#[cfg(not(test))]
#[inline(always)]
pub(crate) fn fault(_: &str) -> io::Result<()> {
    Ok(())
}

#[cfg(not(test))]
#[inline(always)]
#[allow(dead_code)]
pub(crate) fn armed(_: &str) -> bool {
    false
}

/// Synchronisation du fichier d'enregistrements CHANNELS. En test : compte les appels, exécute le crochet du thread (qui peut observer
/// l'état publié ou bloquer) puis échoue si le point `sync_fail` est armé, sans appeler `sync_all`. Témoin logiciel du contrat
/// « sync avant publication » (D85) : il ne qualifie pas la persistance physique.
#[cfg(test)]
pub(crate) fn sync_record(f: &File) -> io::Result<()> {
    SYNC_CALLS.with(|c| c.set(c.get() + 1));
    if let Some(mut hook) = SYNC_HOOK.with(|h| h.borrow_mut().take()) {
        hook();
        SYNC_HOOK.with(|h| *h.borrow_mut() = Some(hook));
    }
    fault("sync_fail")?;
    f.sync_all()
}

#[cfg(not(test))]
#[inline(always)]
pub(crate) fn sync_record(f: &File) -> io::Result<()> {
    f.sync_all()
}

#[cfg(test)]
thread_local! {
    static SYNC_CALLS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    static SYNC_HOOK: std::cell::RefCell<Option<Box<dyn FnMut()>>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn set_sync_hook(hook: Option<Box<dyn FnMut()>>) {
    SYNC_CALLS.with(|c| c.set(0));
    SYNC_HOOK.with(|h| *h.borrow_mut() = hook);
}

#[cfg(test)]
pub(crate) fn sync_calls() -> u32 {
    SYNC_CALLS.with(|c| c.get())
}
