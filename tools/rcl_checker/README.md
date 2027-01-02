# rcl_checker

A prototype that finds misuse of the `rcl` C API without waiting for a crash.

Safe Rust code must never crash, but `rclrs` sits on top of C libraries with rules that the Rust compiler cannot check. An example is that a clock must outlive its timers. Breaking such a rule often goes unnoticed, or crashes once in many runs and far away from the cause.

This library is loaded in front of `rcl`, `rcl_action` and `rcutils` with `LD_PRELOAD`. It tracks every object and every running call, and prints a report with Rust stack traces when a rule is broken.

## Usage

Build it, then preload it into any program or test binary that uses `rclrs`:

```bash
cargo build
LD_PRELOAD=$PWD/target/debug/librcl_checker.so RCL_CHECKER_DELAY_PERCENT=5 <program>
```

Every process prints a summary when it exits. A process that crashes prints no summary, but the reports up to that point are complete.

| Variable | Default | Meaning |
|---|---|---|
| `RCL_CHECKER_DELAY_PERCENT` | 0 | Chance that a call is delayed, which makes races more likely |
| `RCL_CHECKER_DELAY_MAX_US` | 500 | Longest delay in microseconds |
| `RCL_CHECKER_FAIL_PERCENT` | 0 | Chance that a call returns an error instead of running |
| `RCL_CHECKER_FAIL_ONLY` | see `can_fail` in `src/state.rs` | Comma-separated functions that may fail |
| `RCL_CHECKER_SEED` | 1 | Seed of the delays and errors. The same seed does not repeat the same thread schedule |
| `RCL_CHECKER_LOG` | stderr | File that the reports are appended to |
| `RCL_CHECKER_ALLOW_DEBUGGER` | 0 | Set to 1 to let a debugger attach that is not a parent of the process |
| `RCL_CHECKER_ABORT` | 0 | Set to 1 to abort on a violation, for a debugger or a core dump |

## Rules

- **Lifetimes.** An object is not finalized while another one still points to it, and it is not used after it was finalized. Only a node may be finalized before its publishers and other entities while the process exits, because `rclrs` does that to stop the threads of the middleware.
- **Wait sets.** A wait set is cleared between two waits, and only contains objects that still exist.
- **Threads.** Calls that `rcl` documents as not thread-safe do not overlap on the same object. The same goes for every `rcutils_hash_map_t`, which covers the logger levels and the `/rosout` publishers.
- **First use.** Loading the rmw library and initializing logging do not happen on two threads at once.
- **Exit.** No background thread is inside `rcl` while the process exits.

An overlap is reported even if the calls did not touch the same memory this time. Nothing prevented them from doing so.

## Limits

- Only tested on x86-64 Linux with Jazzy and Fast DDS. The struct layouts in `src/state.rs` and some signatures in `src/hooks.rs` depend on the distro.
- The rules only cover the functions that have a hook. It does not replace a sanitizer.
- Events, service introspection and most graph functions are not covered.
- Delays can fail tests that depend on exact timing. That is not a violation.

## Scenarios

`scenarios` contains small programs without unsafe code that trigger known bugs. They test the checker itself: each one must give a report, except for `well_behaved` and `goal_outlives_node`, which must stay silent, and `receiver_into_server`, which hangs without breaking a rule.
