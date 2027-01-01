//! Prints the stack of a crash, so that crashes can be told apart without a debugger.

use crate::report::{config, report};
use std::{backtrace::Backtrace, sync::Once};

/// Installs the handlers. This must run after the Rust runtime installed its own.
pub fn install() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        if config().allow_debugger {
            // SAFETY: This only changes who may attach a debugger to this process.
            unsafe { libc::prctl(libc::PR_SET_PTRACER, libc::PR_SET_PTRACER_ANY) };
        }
        for signal in [
            libc::SIGSEGV,
            libc::SIGBUS,
            libc::SIGABRT,
            libc::SIGILL,
            libc::SIGFPE,
        ] {
            // SAFETY: The handler has the right signature. It allocates and locks, which is not
            // allowed in a signal handler, but the process is lost already and the alarm in it
            // ends a deadlock.
            unsafe {
                let mut action: libc::sigaction = std::mem::zeroed();
                action.sa_sigaction = on_crash as *const () as usize;
                action.sa_flags = libc::SA_RESETHAND;
                libc::sigaction(signal, &action, std::ptr::null_mut());
            }
        }
    });
}

extern "C" fn on_crash(signal: i32) {
    // SAFETY: alarm has no preconditions.
    unsafe { libc::alarm(5) };
    let stack = Backtrace::force_capture();
    report(
        &format!("signal {signal} in {}", place(&stack)),
        &[("crash", &stack)],
    );
    // Returning repeats the crash with the default action, which ends the process.
}

/// The innermost function that belongs to ROS or the middleware.
fn place(stack: &Backtrace) -> String {
    let text = stack.to_string();
    text.lines()
        .filter_map(|line| line.trim_start().split_once(": ").map(|(_, name)| name))
        .filter(|name| !name.contains("rcl_checker::"))
        .find(|name| {
            ["rcl", "rmw", "rcutils", "eprosima"]
                .iter()
                .any(|part| name.contains(part))
        })
        .unwrap_or("an unknown function")
        .to_owned()
}
