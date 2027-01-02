//! Changing logger levels while other threads use `rclrs`.
//!
//! `rcl` looks up logger levels in most of its functions, in a map that is not
//! protected against changes from other threads. A mistake here crashes the
//! whole test program, see <https://github.com/ros2-rust/ros2_rust/issues/750>.

use rclrs::*;
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    thread,
    time::Duration,
};

#[test]
fn levels_can_change_while_executors_spin() {
    const SETTERS: usize = 2;
    const CHANGES: usize = 10_000;

    let calls = Arc::new(AtomicUsize::new(0));
    let mut commands = Vec::new();
    let mut spinners = Vec::new();

    for i in 0..2 {
        let calls = Arc::clone(&calls);
        let mut executor = Context::default().create_basic_executor();
        commands.push(executor.commands().clone());

        spinners.push(thread::spawn(move || {
            let node = executor.create_node(&*format!("level_race_{i}")).unwrap();
            // Every call of a timer makes rcl look up a level.
            let _timer = node
                .create_timer_repeating(Duration::ZERO, move || {
                    calls.fetch_add(1, Ordering::Relaxed);
                })
                .unwrap();
            executor.spin(SpinOptions::default()).first_error()
        }));
    }

    let setters: Vec<_> = (0..SETTERS)
        .map(|setter| {
            thread::spawn(move || {
                for i in 0..CHANGES {
                    // New names make the map grow, which frees its old memory.
                    let logger = Logger::new(format!("level_race.{setter}.{i}")).unwrap();
                    logger.set_level(LogSeverity::Info).unwrap();
                }
            })
        })
        .collect();
    for setter in setters {
        setter.join().unwrap();
    }

    // The executors still work afterwards.
    let calls_so_far = calls.load(Ordering::Relaxed);
    thread::sleep(Duration::from_millis(100));
    assert!(calls.load(Ordering::Relaxed) > calls_so_far);

    for commands in commands {
        commands.halt_spinning();
    }
    for spinner in spinners {
        spinner.join().unwrap().unwrap();
    }
}
