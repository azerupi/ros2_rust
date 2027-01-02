# api_fuzzer

Runs random programs against the public API of `rclrs`, to find crashes that safe Rust code should never be able to cause.

A program is a list of steps for one or more threads, such as creating a node, publishing, spinning or dropping something. Callbacks have their own small list of steps, so they can also create, drop and replace things. Every program runs in its own process together with [`rcl_checker`](../rcl_checker/README.md), which reports misuse of `rcl` even when nothing crashes.

There is no unsafe code in here. Every crash is a bug in `rclrs` or below it.

## Usage

Run these inside an environment with ROS 2, from this directory. Build `../rcl_checker` first.

```bash
cargo run fuzz --seconds 60                      # run random programs, save findings to findings/
cargo run shrink findings/<id>.json '<text>'     # remove steps while the finding still appears
cargo run count cases/pr-719.json                # run one program 40 times
```

Each finding has an `<id>.json` with the shortest program so far and an `<id>.txt` with the stacks.

Some programs have a second process in the same ROS domain. It runs its own random program again and again, and is sometimes killed. It runs without the checker, but a crash of it is a finding too.

It looks for rule violations, crashes, hangs and panics inside of `rclrs`. Hangs need `gdb` to show where the threads wait. Use `--limit 3` to shorten a hang faster.

## Other middleware

Set `RMW_IMPLEMENTATION` to test with `rmw_cyclonedds_cpp` or `rmw_zenoh_cpp`. Zenoh needs a running router (`ros2 run rmw_zenoh_cpp rmw_zenohd`), otherwise the processes do not find each other. All jobs share that router.

Many crashes at exit with these two come from the middleware itself: until [ros2/rmw_implementation#328](https://github.com/ros2/rmw_implementation/pull/328) is released, ROS unloads its library while its threads still run.

## Errors on purpose

`--with faults` makes 1 to 30% of the calls from `rclrs` to `rcl` return an error instead of running. That tests the code that handles errors, which otherwise hardly ever runs. Each finding lists the calls that failed in its `.txt`.

Only functions that can fail with valid arguments are used, see `can_fail` in `rcl_checker/src/state.rs`. The others can be chosen by name with `RCL_CHECKER_FAIL_ONLY`, but then a finding may not be possible in reality. So look for a way to get the same error without this option before you report one.

## AddressSanitizer

A use of freed memory often goes unnoticed, because the memory still looks right. AddressSanitizer reports it when it happens in code that was built with the checks. `asan.sh` runs the fuzzer with it:

```bash
./asan.sh libraries           # once: build rcl, the middleware and Fast DDS with the checks
./asan.sh fuzz --seconds 60   # the same arguments as without
```

The libraries are built from source at the versions that are installed, because the installed ones have no checks. Without that step only `rclrs` itself would be checked. The generated message libraries are still the installed ones, so mistakes inside of them are only noticed by the `malloc` checks.

Programs run about a quarter slower, and their timing is different. A race that the normal build finds may not appear here, so use both.

## Known bugs

`known.txt` lists bugs that are only counted. This branch is based on `fuzz/known-fixes`, which merges the fixes of all known bugs, so only bugs without a fix are left in the list. Some operations can hide other problems if their bugs come back. `--without` followed by a list such as `clock,level` turns them off:

- `clock`: clocks with a time source, and timers that use them
- `level`: changing log levels (issue #750 has no fix yet)
- `panic`: panics inside callbacks
- `exit`: ending the process in the middle of a program, from any thread or by returning from `main`
- `peer`: the second process

Some known bugs are avoided instead, because they crash in too many different ways:

- Programs that exit from a thread create a node first, since exiting during the first node creation is not safe.
- Programs that exit early do not use loaned messages, since exiting while one is alive crashes in Fast DDS.
- Elements of dynamic message sequences are only swapped with `--with elements`, which finds a use after free.
- Nodes in a domain that does not exist are only created with `--with domain`, because Fast DDS then ends the process.

`cases` has shortened programs for known bugs. They must not give a finding on this branch. `count` also shows how many runs reached the end, because a program that does not start gives no finding either. It saves the stacks of each finding as `<id>.txt` too.

## How to read the results

- The list of operations shows how often each one did something. An operation that rarely does anything is not tested well.
- No finding does not mean that there is no bug. Before trusting the silence, check that the fuzzer finds a bug of that kind when its fix is removed.
- A seed gives the same program again, but not the same timing of the threads.
- Every job uses its own ROS domain, starting at `--domain`. Do not run two fuzzers on the same domains. Some contexts use the domain 50 above that one.
- `fastdds.xml` keeps the programs on this machine and turns shared memory off. A killed process can leave its shared memory locked, and then every later program in that domain hangs.
