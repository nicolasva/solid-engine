//! Points de panne déterministes (tests unitaires uniquement) : `fault("point")` renvoie une erreur E/S injectée si le thread courant l'a armée.
//! Hors `cfg(test)` : no-op sans coût. Une injection de faute n'est pas une qualification du stockage physique.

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
