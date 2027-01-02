//! Prints violations and keeps count of them.

use std::{
    backtrace::Backtrace,
    collections::BTreeMap,
    fmt::Write as _,
    fs::OpenOptions,
    io::Write as _,
    sync::{Mutex, OnceLock},
};

/// Settings from the environment.
pub struct Config {
    /// Abort on the first violation, so that a debugger or core dump shows the exact state.
    pub abort: bool,
    /// Let any process of the user attach a debugger, which Linux often only allows a parent.
    pub allow_debugger: bool,
    /// Append the reports to this file instead of writing them to stderr.
    log_file: Option<String>,
    /// Chance in percent that a call is delayed.
    pub delay_percent: u64,
    /// Longest delay in microseconds.
    pub delay_max_us: u64,
    /// Chance in percent that a call returns an error instead of running.
    pub fail_percent: u64,
    /// Only let these functions fail. Empty for all of them.
    pub fail_only: Vec<String>,
    /// Seed for the delays and errors.
    pub seed: u64,
}

pub fn config() -> &'static Config {
    static CONFIG: OnceLock<Config> = OnceLock::new();
    CONFIG.get_or_init(|| {
        let number = |name: &str| std::env::var(name).ok().and_then(|v| v.parse().ok());
        Config {
            abort: number("RCL_CHECKER_ABORT") == Some(1),
            allow_debugger: number("RCL_CHECKER_ALLOW_DEBUGGER") == Some(1),
            log_file: std::env::var("RCL_CHECKER_LOG").ok(),
            delay_percent: number("RCL_CHECKER_DELAY_PERCENT").unwrap_or(0),
            delay_max_us: number("RCL_CHECKER_DELAY_MAX_US").unwrap_or(500),
            fail_percent: number("RCL_CHECKER_FAIL_PERCENT").unwrap_or(0),
            fail_only: std::env::var("RCL_CHECKER_FAIL_ONLY")
                .map(|names| names.split(',').map(str::to_owned).collect())
                .unwrap_or_default(),
            seed: number("RCL_CHECKER_SEED").unwrap_or(1),
        }
    })
}

/// How often each distinct violation was seen.
static COUNTS: Mutex<BTreeMap<String, usize>> = Mutex::new(BTreeMap::new());

/// Reports a violation, and aborts if the settings ask for it.
pub fn violation(title: &str, stacks: &[(&str, &Backtrace)]) {
    report(title, stacks);
    if config().abort {
        std::process::abort();
    }
}

/// Prints a violation. Only the first occurrence of each `title` is printed in full.
pub fn report(title: &str, stacks: &[(&str, &Backtrace)]) {
    let first = {
        let mut counts = COUNTS.lock().unwrap();
        let count = counts.entry(title.to_owned()).or_default();
        *count += 1;
        *count == 1
    };
    if first {
        let mut text = format!("\n=== rcl_checker: {title}\n");
        for (label, stack) in stacks {
            let _ = write!(text, "--- {label}\n{}", shorten(stack));
        }
        emit(&text);
    }
}

/// Prints how much was checked and how often each violation was seen.
pub fn summary(calls: u64, objects: u64) {
    let counts = COUNTS.lock().unwrap();
    let mut text = format!(
        "\n=== rcl_checker summary: {calls} calls, {objects} objects, {} distinct violations\n",
        counts.len()
    );
    for (title, count) in counts.iter() {
        let _ = writeln!(text, "{count:6}x {title}");
    }
    emit(&text);
}

pub fn emit(text: &str) {
    let file = config()
        .log_file
        .as_ref()
        .and_then(|path| OpenOptions::new().create(true).append(true).open(path).ok());
    match file {
        Some(mut file) => drop(file.write_all(text.as_bytes())),
        None => drop(std::io::stderr().write_all(text.as_bytes())),
    }
}

/// Removes the frames of the checker, the standard library and the test harness.
fn shorten(stack: &Backtrace) -> String {
    let text = stack.to_string();
    let mut out = String::new();
    let mut keep = false;
    for line in text.lines() {
        let trimmed = line.trim_start();
        if let Some(location) = trimmed.strip_prefix("at ") {
            if keep {
                let _ = writeln!(out, "        at {location}");
            }
            continue;
        }

        let name = trimmed.split_once(": ").map_or(trimmed, |(_, name)| name);
        keep = ![
            "rcl_checker::",
            "<rcl_checker::",
            "<unknown>",
            "std::",
            "core::",
            "alloc::",
            "test::",
            "<core::",
            "<alloc::",
            "__rust",
            "start_thread",
            "clone",
        ]
        .iter()
        .any(|prefix| name.starts_with(prefix));
        if keep {
            let _ = writeln!(out, "    {name}");
        }
    }
    out
}
