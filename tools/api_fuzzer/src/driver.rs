//! Runs programs in their own processes and sorts out what went wrong.

use crate::program::{Features, Program};
use std::{
    collections::BTreeMap,
    fs,
    io::Read,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Mutex,
    },
    thread,
    time::{Duration, Instant},
};

pub struct Settings {
    pub out: PathBuf,
    pub jobs: usize,
    pub features: Features,
    /// Every job uses its own ROS domain, starting at this one.
    pub first_domain: usize,
    /// How long a program may run. They normally finish within a second.
    pub limit: Duration,
}

/// What one run of a program showed.
pub struct Outcome {
    /// One line per problem, the most useful one first.
    pub findings: Vec<String>,
    /// The reports of the checker and the output of the program.
    pub log: String,
    /// Whether the program reached its end, so that no finding means something.
    pub is_finished: bool,
}

/// Runs a program once. `job` selects the ROS domain.
pub fn run_once(settings: &Settings, program: &Program, job: usize, seed: u64) -> Outcome {
    let dir = settings.out.join(format!("job-{job}"));
    fs::create_dir_all(&dir).unwrap();
    let (case, report, output) = (
        dir.join("case.json"),
        dir.join("report.txt"),
        dir.join("output.txt"),
    );
    fs::write(&case, serde_json::to_string(program).unwrap()).unwrap();
    let _ = fs::remove_file(&report);
    let stderr = fs::File::create(&output).unwrap();

    let checker =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../rcl_checker/target/debug/librcl_checker.so");
    assert!(checker.exists(), "build tools/rcl_checker first");
    let mut child = Command::new(std::env::current_exe().unwrap())
        .arg("case")
        .arg(&case)
        .env("LD_PRELOAD", checker)
        .env("RCL_CHECKER_LOG", &report)
        .env("RCL_CHECKER_SEED", seed.to_string())
        .env("RCL_CHECKER_DELAY_PERCENT", program.delay.0.to_string())
        .env("RCL_CHECKER_DELAY_MAX_US", program.delay.1.to_string())
        .env("RCL_CHECKER_ALLOW_DEBUGGER", "1")
        .env("ROS_DOMAIN_ID", (settings.first_domain + job).to_string())
        .env("ROS_AUTOMATIC_DISCOVERY_RANGE", "LOCALHOST")
        // Crashed processes would leave shared memory files behind.
        .env("FASTDDS_BUILTIN_TRANSPORTS", "UDPv4")
        // Fills memory that is freed, so that using it afterwards has an effect.
        .env("MALLOC_PERTURB_", "165")
        .env("ROS_LOG_DIR", &dir)
        .stdout(Stdio::null())
        .stderr(stderr)
        .spawn()
        .unwrap();

    let start = Instant::now();
    let mut hang = None;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if start.elapsed() > settings.limit {
            hang = Some(stacks(child.id()));
            child.kill().unwrap();
            break child.wait().unwrap();
        }
        thread::sleep(Duration::from_millis(5));
    };

    let report = read(&report);
    let output = read(&output);
    let mut findings = Vec::new();
    for line in report.lines() {
        if let Some(title) = line.strip_prefix("=== rcl_checker: ") {
            // Any function can be the one that runs at that moment, so do not tell them apart.
            let title = match title.split_once(" on a background thread while") {
                Some(_) => "a background thread uses rcl while the process exits",
                None => title,
            };
            if !title.starts_with("other side") && !findings.contains(&title.to_owned()) {
                findings.push(title.to_owned());
            }
        }
    }
    let crashed = findings
        .iter()
        .any(|finding| finding.starts_with("signal "));
    if let (Some(signal), None, false) = (status.signal(), &hang, crashed) {
        findings.push(format!("signal {signal} without a report"));
    }
    if let (Some(code @ 1..), false) = (status.code(), output.contains("PANIC ")) {
        findings.push(format!("exit code {code} without a report"));
    }
    if let Some(stacks) = &hang {
        findings.push(format!("hang: {}", waiting(stacks)));
    }
    // Only the first panic, since the others are often caused by the lock that it poisoned.
    let mut panics = output
        .lines()
        .filter_map(|line| line.strip_prefix("PANIC "));
    findings.extend(
        panics
            .find(|panic| !panic.contains("requested by the program"))
            .map(|panic| format!("panic at {panic}")),
    );
    let log = format!(
        "{report}\n--- output\n{output}\n{}",
        hang.unwrap_or_default()
    );

    // rcl creates a log file for every process.
    for entry in fs::read_dir(&dir).unwrap().flatten() {
        if entry
            .path()
            .extension()
            .is_some_and(|extension| extension == "log")
        {
            let _ = fs::remove_file(entry.path());
        }
    }
    Outcome {
        findings,
        is_finished: output.contains("OPERATION "),
        log,
    }
}

fn read(path: &Path) -> String {
    let mut text = Vec::new();
    if let Ok(mut file) = fs::File::open(path) {
        let _ = file.read_to_end(&mut text);
    }
    String::from_utf8_lossy(&text).into_owned()
}

/// The stacks of all threads of a process that hangs.
fn stacks(process: u32) -> String {
    Command::new("timeout")
        .args([
            "20",
            "gdb",
            "-q",
            "-batch",
            "-nx",
            "-ex",
            "set debuginfod enabled off",
        ])
        .args(["-ex", "thread apply all bt", "-p", &process.to_string()])
        .stderr(Stdio::null())
        .output()
        .map(|output| String::from_utf8_lossy(&output.stdout).into_owned())
        .unwrap_or_default()
}

/// The innermost rclrs function of every thread that is inside of rclrs.
fn waiting(stacks: &str) -> String {
    let mut functions: Vec<String> = stacks
        .split("\nThread ")
        .filter_map(|thread| {
            thread.lines().find_map(|line| {
                let name = line.strip_prefix('#')?;
                let name = name.split_once(" in ").map_or(name, |(_, name)| name);
                // Not the frames that only mention rclrs as a type parameter.
                if !name.starts_with("rclrs::") {
                    return None;
                }
                let end = name.find(['<', '(', ' ', ',']).unwrap_or(name.len());
                Some(name[..end].to_owned())
            })
        })
        .collect();
    functions.sort();
    functions.dedup();
    functions.join(", ")
}

/// Reads the list of known bugs.
fn known() -> Vec<(String, String)> {
    read(&Path::new(env!("CARGO_MANIFEST_DIR")).join("known.txt"))
        .lines()
        .filter(|line| !line.starts_with('#'))
        .filter_map(|line| line.split_once(" => "))
        .map(|(text, label)| (text.to_owned(), label.to_owned()))
        .collect()
}

/// Runs random programs until the time is over, and saves one program for every new finding.
pub fn fuzz(settings: &Settings, first_seed: u64, time: Duration) {
    let known = known();
    let start = Instant::now();
    let next = AtomicU64::new(first_seed);
    // The number of times and the shortest program for every finding.
    let found: Mutex<BTreeMap<String, (usize, usize)>> = Mutex::default();
    let runs = AtomicUsize::new(0);
    let operations: Mutex<BTreeMap<String, (usize, usize)>> = Mutex::default();
    thread::scope(|scope| {
        for job in 0..settings.jobs {
            let (known, next, found, runs) = (&known, &next, &found, &runs);
            let operations = &operations;
            scope.spawn(move || {
                while start.elapsed() < time {
                    let seed = next.fetch_add(1, Ordering::Relaxed);
                    let program = Program::generate(seed, settings.features);
                    let outcome = run_once(settings, &program, job, seed);
                    runs.fetch_add(1, Ordering::Relaxed);
                    for line in outcome.log.lines() {
                        let words: Vec<_> = line.split(' ').collect();
                        if let ["OPERATION", name, tried, succeeded] = words[..] {
                            let mut operations = operations.lock().unwrap();
                            let entry = operations.entry(name.to_owned()).or_default();
                            entry.0 += tried.parse::<usize>().unwrap();
                            entry.1 += succeeded.parse::<usize>().unwrap();
                        }
                    }
                    for finding in outcome.findings {
                        let label = known.iter().find(|(text, _)| finding.contains(text));
                        let title = match label {
                            Some((_, label)) => format!("known: {label}"),
                            None => finding.clone(),
                        };
                        let mut found = found.lock().unwrap();
                        let entry = found.entry(title).or_insert((0, usize::MAX));
                        entry.0 += 1;
                        if program.len() < entry.1 {
                            entry.1 = program.len();
                            if label.is_none() {
                                save(settings, &finding, &program, &outcome.log);
                            }
                        }
                    }
                }
            });
        }
    });

    println!("Operations that did something, of all that were tried:");
    for (name, (tried, succeeded)) in operations.into_inner().unwrap() {
        print!("{name} {succeeded}/{tried}  ");
    }
    println!();
    println!(
        "{} programs, seeds {first_seed} to {}",
        runs.into_inner(),
        next.into_inner() - 1
    );
    let mut found: Vec<_> = found.into_inner().unwrap().into_iter().collect();
    found.sort_by_key(|(_, (count, _))| std::cmp::Reverse(*count));
    for (finding, (count, len)) in found {
        println!(
            "{count:5}x  {len:3} steps  {}  {finding}",
            file_name(&finding)
        );
    }
}

fn file_name(finding: &str) -> String {
    // FNV-1a, a short and stable name.
    let hash = finding
        .bytes()
        .fold(0xcbf2_9ce4_8422_2325u64, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x100_0000_01b3)
        });
    format!("{:08x}", hash as u32)
}

fn save(settings: &Settings, finding: &str, program: &Program, log: &str) {
    let base = settings.out.join(file_name(finding));
    fs::write(
        base.with_extension("json"),
        serde_json::to_string_pretty(program).unwrap(),
    )
    .unwrap();
    fs::write(base.with_extension("txt"), format!("{finding}\n\n{log}")).unwrap();
}

/// Runs a program several times and returns how often the finding appeared. Stops early
/// once it appeared `enough` times.
fn repeat(
    settings: &Settings,
    program: &Program,
    finding: &str,
    times: usize,
    enough: usize,
) -> (usize, usize) {
    let next = AtomicUsize::new(0);
    let hits = AtomicUsize::new(0);
    thread::scope(|scope| {
        for job in 0..settings.jobs {
            let (next, hits) = (&next, &hits);
            scope.spawn(move || loop {
                let run = next.fetch_add(1, Ordering::Relaxed);
                if run >= times || hits.load(Ordering::Relaxed) >= enough {
                    break;
                }
                let outcome = run_once(settings, program, job, run as u64);
                if outcome.findings.iter().any(|other| other.contains(finding)) {
                    hits.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
    });
    (hits.into_inner(), next.into_inner().min(times))
}

/// Removes steps for as long as the finding still appears.
pub fn shrink(settings: &Settings, mut program: Program, finding: &str, time: Duration) -> Program {
    let start = Instant::now();
    let (hits, runs) = repeat(settings, &program, finding, 40, 40);
    println!("appears in {hits} of {runs} runs, {} steps", program.len());
    if hits == 0 {
        return program;
    }
    // Enough runs to miss a program that still works only once in about 20 times.
    let rate = (hits as f64 / runs as f64).min(0.95);
    let times = ((0.05f64.ln() / (1.0 - rate).ln()).ceil() as usize).clamp(2, 60);

    let still_fails = |candidate: &Program| {
        start.elapsed() < time && repeat(settings, candidate, finding, times, 1).0 > 0
    };
    let mut changed = true;
    while changed && start.elapsed() < time {
        changed = false;
        let candidate = program.without_owned();
        if serde_json::to_string(&candidate).unwrap() != serde_json::to_string(&program).unwrap()
            && still_fails(&candidate)
        {
            program = candidate;
        }

        let mut chunk = program.lists().into_iter().max().unwrap_or(1).div_ceil(2);
        loop {
            let mut list = 0;
            while list < program.lists().len() {
                // From the end, because later steps depend on earlier ones.
                let mut position = program.lists()[list];
                while position > 0 {
                    let begin = position.saturating_sub(chunk);
                    let candidate = program.without(list, begin, position - begin);
                    if still_fails(&candidate) {
                        program = candidate;
                        changed = true;
                    }
                    position = begin;
                }
                list += 1;
            }
            if chunk == 1 {
                break;
            }
            chunk = chunk.div_ceil(2);
        }
    }

    let (hits, runs) = repeat(settings, &program, finding, 40, 40);
    println!(
        "shortened to {} steps, appears in {hits} of {runs} runs",
        program.len()
    );
    program
}

/// Runs a program several times and counts all findings.
pub fn count(settings: &Settings, program: &Program, times: usize) {
    let counts: Mutex<BTreeMap<String, usize>> = Mutex::default();
    let (next, finished) = (AtomicUsize::new(0), AtomicUsize::new(0));
    thread::scope(|scope| {
        for job in 0..settings.jobs {
            let (counts, next, finished) = (&counts, &next, &finished);
            scope.spawn(move || loop {
                let run = next.fetch_add(1, Ordering::Relaxed);
                if run >= times {
                    break;
                }
                let outcome = run_once(settings, program, job, run as u64);
                finished.fetch_add(usize::from(outcome.is_finished), Ordering::Relaxed);
                for finding in outcome.findings {
                    *counts.lock().unwrap().entry(finding).or_default() += 1;
                }
            });
        }
    });
    for (finding, count) in counts.into_inner().unwrap() {
        println!("{count:5} of {times}  {finding}");
    }
    let finished = finished.into_inner();
    println!("{finished:5} of {times}  reached the end of the program");
}
