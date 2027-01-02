//! Random settings: quality of service, and arguments of contexts and nodes.

use crate::program::Random;
use rclrs::*;
use std::time::Duration;

/// A random quality of service profile, which says how messages are kept and delivered. Two ends
/// of a topic only connect if their profiles fit together, so many of these do not.
pub fn qos(random: &mut Random) -> QoSProfile {
    let mut qos = match random.below(8) {
        0 => QoSProfile::sensor_data_default(),
        1 => QoSProfile::services_default(),
        2 => QoSProfile::parameter_events_default(),
        3 => QoSProfile::system_default(),
        4 => QoSProfile::action_status_default(),
        5 => QoSProfile::best_available(),
        _ => QoSProfile::topics_default(),
    };

    // A larger depth can reserve a lot of memory.
    let depth = [0, 1, 2, 10, 1000][random.below(5) as usize];
    for _ in 0..random.below(4) {
        match random.below(7) {
            0 => qos.history = QoSHistoryPolicy::KeepLast { depth },
            1 => qos.history = QoSHistoryPolicy::SystemDefault { depth },
            2 => qos = qos.keep_all(),
            3 => {
                qos.reliability = [
                    QoSReliabilityPolicy::SystemDefault,
                    QoSReliabilityPolicy::Reliable,
                    QoSReliabilityPolicy::BestEffort,
                    QoSReliabilityPolicy::BestAvailable,
                ][random.below(4) as usize];
            }
            4 => {
                qos.durability = [
                    QoSDurabilityPolicy::SystemDefault,
                    QoSDurabilityPolicy::TransientLocal,
                    QoSDurabilityPolicy::Volatile,
                    QoSDurabilityPolicy::BestAvailable,
                ][random.below(4) as usize];
            }
            5 => {
                qos.liveliness = [
                    QoSLivelinessPolicy::SystemDefault,
                    QoSLivelinessPolicy::Automatic,
                    QoSLivelinessPolicy::ManualByTopic,
                    QoSLivelinessPolicy::BestAvailable,
                ][random.below(4) as usize];
                qos.liveliness_lease = duration(random);
            }
            _ => {
                qos.deadline = duration(random);
                qos.lifespan = duration(random);
                qos.avoid_ros_namespace_conventions = random.below(4) == 0;
            }
        }
    }

    qos
}

fn duration(random: &mut Random) -> QoSDuration {
    // With a very short deadline, Cyclone DDS before version 11 is so busy counting missed
    // deadlines that the publisher or subscription can never be destroyed. rclrs turns zero into
    // 1 ns, so that is affected too.
    let is_cyclone = std::env::var("RMW_IMPLEMENTATION").is_ok_and(|rmw| rmw.contains("cyclone"));
    let (zero, shortest) = if is_cyclone {
        (Duration::from_millis(1), Duration::from_millis(1))
    } else {
        (Duration::ZERO, Duration::from_nanos(1))
    };

    [
        QoSDuration::SystemDefault,
        QoSDuration::Infinite,
        QoSDuration::Custom(zero),
        QoSDuration::Custom(shortest),
        QoSDuration::Custom(Duration::from_millis(1)),
        QoSDuration::Custom(Duration::from_millis(100)),
        QoSDuration::Custom(Duration::MAX),
    ][random.below(7) as usize]
}

/// How long an action server keeps the result of a finished goal.
pub fn expiration(random: &mut Random) -> Duration {
    [
        Duration::ZERO,
        Duration::from_millis(1),
        Duration::from_secs(60),
        Duration::MAX,
    ][random.below(4) as usize]
}

/// Random command line arguments of ROS. They override parameters and rename things.
pub fn arguments(random: &mut Random) -> Vec<String> {
    let choices = [
        ["-p", "fuzz_0:=7"],
        ["-p", "fuzz_0:=text"],
        ["-p", "fuzz_1:=[1, 2, 3]"],
        ["-p", "fuzz_1:=[a, b]"],
        ["-p", "fuzz.a:=1.5"],
        ["-p", "fuzz.a.b:=[true, false]"],
        ["-p", "fuzz_0:=[]"],
        ["-p", "fuzz_1:=~"],
        ["-p", "fuzz_1:node.fuzz_0:=3"],
        ["-p", "use_sim_time:=true"],
        ["-r", "fuzz_topic_0:=fuzz_topic_1"],
        ["-r", "__ns:=/other"],
        ["-r", "__node:=renamed"],
        // Not valid
        ["-p", "fuzz_0"],
        ["-r", "a b:=c"],
        ["--params-file", "/does/not/exist"],
    ];

    let mut arguments = vec!["--ros-args".to_owned()];
    for _ in 0..random.below(4) {
        // Mostly valid, because a single invalid one refuses all of them.
        let choice = if random.below(10) == 0 {
            random.below(choices.len() as u64)
        } else {
            random.below(choices.len() as u64 - 3)
        };
        arguments.extend(choices[choice as usize].map(str::to_owned));
    }
    if random.below(6) == 0 {
        arguments.push("--disable-rosout-logs".to_owned());
    }
    arguments
}
