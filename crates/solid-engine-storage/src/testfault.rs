//! Deterministic fault points (unit tests only): `fault("point")` returns an injected I/O error if the current thread has armed it.
//! Outside `cfg(test)`: zero-cost no-op. A fault injection is not a qualification of physical storage.

use std::fs::File;
use std::io;

#[cfg(test)]
thread_local! {
    static ARMED: std::cell::RefCell<Option<&'static str>> = const { std::cell::RefCell::new(None) };
    static PASSES: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn arm(point: Option<&'static str>) {
    arm_after(0, point);
}

/// The point only fails after `passes` passages.
#[cfg(test)]
pub(crate) fn arm_after(passes: u32, point: Option<&'static str>) {
    PASSES.set(passes);
    ARMED.with(|a| *a.borrow_mut() = point);
}

#[cfg(test)]
pub(crate) fn armed(point: &str) -> bool {
    ARMED.with(|a| a.borrow().is_some_and(|p| p == point))
}

#[cfg(test)]
pub(crate) fn fault(point: &str) -> io::Result<()> {
    if armed(point) {
        let Some(passes) = PASSES.get().checked_sub(1) else {
            return Err(io::Error::other(format!("injected fault at {point}")));
        };
        PASSES.set(passes);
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
pub(crate) fn armed(_: &str) -> bool {
    false
}

/// Synchronization of the CHANNELS records file. In test: counts the calls, runs the thread's hook (which may observe
/// the published state or block), then fails if the `sync_fail` point is armed, without calling `sync_all`. Software witness of the
/// "sync before publication" contract (D85): it does not qualify physical persistence.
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
