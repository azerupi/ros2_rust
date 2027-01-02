//! Runs random programs against the public API of `rclrs` to find crashes.
//!
//! There is no unsafe code here, so every crash is a bug in `rclrs` or below it. See
//! `README.md` for how to use it.
#![forbid(unsafe_code)]

mod driver;
mod messages;
mod parameters;
mod program;
mod settings;
mod world;

use driver::Settings;
use program::{Features, Program};
use std::{fs, io::Write, path::PathBuf, time::Duration};

const USAGE: &str = "
api_fuzzer fuzz                      run random programs
api_fuzzer shrink <program> <text>   shorten a program that gives a finding with this text
api_fuzzer count <program>           run a program 40 times and count the findings
api_fuzzer show <seed>               print the program of a seed

Options: --seconds <n> --jobs <n> --seed <n> --domain <n> --limit <n> --out <dir> --executable <path> --sanitizer <libasan.so> --without clock,level,panic,exit,peer --with elements,domain,faults";

fn main() {
    let mut words = Vec::new();
    let (mut seconds, mut seed) = (50, 1);
    let mut settings = Settings {
        out: PathBuf::from("findings"),
        jobs: 12,
        features: Features {
            clock: true,
            level: true,
            panic: true,
            exit: true,
            elements: false,
            peer: true,
            domain: false,
            faults: false,
        },
        first_domain: 101,
        executable: std::env::current_exe().unwrap(),
        sanitizer: None,
        limit: Duration::from_secs(12),
    };
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let mut value = || args.next().expect(USAGE);
        match arg.as_str() {
            "--seconds" => seconds = value().parse().expect(USAGE),
            "--seed" => seed = value().parse().expect(USAGE),
            "--jobs" => settings.jobs = value().parse().expect(USAGE),
            "--limit" => settings.limit = Duration::from_secs(value().parse().expect(USAGE)),
            "--domain" => settings.first_domain = value().parse().expect(USAGE),
            "--executable" => settings.executable = value().into(),
            "--sanitizer" => settings.sanitizer = Some(value().into()),
            "--out" => settings.out = value().into(),
            "--without" => {
                let list = value();
                settings.features = Features {
                    clock: !list.contains("clock"),
                    level: !list.contains("level"),
                    panic: !list.contains("panic"),
                    exit: !list.contains("exit"),
                    peer: !list.contains("peer"),
                    ..settings.features
                };
            }
            "--with" => {
                let list = value();
                settings.features.elements = list.contains("elements");
                settings.features.domain = list.contains("domain");
                settings.features.faults = list.contains("faults");
            }
            _ => words.push(arg),
        }
    }

    let load = |path: &str| -> Program {
        serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap()
    };
    let time = Duration::from_secs(seconds);
    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    match words[..] {
        ["fuzz"] => driver::fuzz(&settings, seed, time),
        ["shrink", path, finding] => {
            let program = driver::shrink(&settings, load(path), finding, time);
            let path = PathBuf::from(path).with_extension("min.json");
            fs::write(&path, serde_json::to_string_pretty(&program).unwrap()).unwrap();
            println!("{}", serde_json::to_string(&program).unwrap());
        }
        ["count", path] => driver::count(&settings, &load(path), 40),
        ["show", seed] => {
            let program = Program::generate(seed.parse().expect(USAGE), settings.features);
            println!("{}", serde_json::to_string_pretty(&program).unwrap());
        }
        // Used by the other commands, in a new process for every program.
        ["case", path] => {
            std::panic::set_hook(Box::new(|info| {
                let place = info
                    .location()
                    .map(|l| format!("{}:{}", l.file(), l.line()));
                let text = info.to_string();
                let message = text.lines().skip(1).collect::<Vec<_>>().join(" ");
                // In one write, so that logs from other threads cannot end up in the middle.
                let line = format!("PANIC {}: {message}\n", place.unwrap_or_default());
                let _ = std::io::stderr().write_all(line.as_bytes());
                eprintln!("{}", std::backtrace::Backtrace::force_capture());
            }));
            world::run_program(&load(path));
        }
        _ => panic!("{USAGE}"),
    }
}
