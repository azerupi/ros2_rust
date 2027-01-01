//! Checks how a process uses the `rcl` C API, without waiting for a crash.
//!
//! The library is loaded with `LD_PRELOAD` and sits in front of `rcl`, `rcl_action` and
//! `rcutils`. It reports calls that break the contract of those libraries, such as finalizing
//! a clock that a timer still points to, even when the process happens to survive them.
//!
//! See `README.md` for the rules and the environment variables.

mod crash;
mod hooks;
mod report;
mod state;
