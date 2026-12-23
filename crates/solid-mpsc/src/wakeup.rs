//! Consumer wake-up through a descriptor (typically an `eventfd`), signaled outside the lock.

#[cfg(feature = "fault-injection")]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicI32, Ordering};

pub(crate) struct Wakeup {
    /// Negative: no descriptor registered.
    fd: AtomicI32,
    #[cfg(feature = "fault-injection")]
    suppressed: AtomicBool,
}

impl Wakeup {
    pub(crate) fn new() -> Self {
        Wakeup {
            fd: AtomicI32::new(-1),
            #[cfg(feature = "fault-injection")]
            suppressed: AtomicBool::new(false),
        }
    }

    pub(crate) fn set_fd(&self, fd: i32) {
        self.fd.store(fd, Ordering::SeqCst);
    }

    #[cfg(feature = "fault-injection")]
    pub(crate) fn suppress(&self, on: bool) {
        self.suppressed.store(on, Ordering::SeqCst);
    }

    /// Writes the 8-byte value 1 (`eventfd` increment) on the registered descriptor; a failure is ignored.
    pub(crate) fn signal(&self) {
        let fd = self.fd.load(Ordering::SeqCst);
        #[cfg(feature = "fault-injection")]
        let fd = if self.suppressed.load(Ordering::SeqCst) {
            -1
        } else {
            fd
        };
        if fd >= 0 {
            extern "C" {
                fn write(fd: i32, buf: *const std::ffi::c_void, n: usize) -> isize;
            }
            let one = 1u64.to_ne_bytes();
            // SAFETY: `one` is a live 8-byte buffer for the duration of the call.
            unsafe { write(fd, one.as_ptr().cast(), 8) };
        }
    }
}
