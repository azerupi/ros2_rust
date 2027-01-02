#!/bin/bash
# Runs the fuzzer with AddressSanitizer, which reports every use of memory that was freed or never
# belonged to the program, also if nothing crashes.
#
#   ./asan.sh libraries         download and build the ROS libraries that are installed, with checks
#   ./asan.sh fuzz --seconds 60 build the fuzzer with checks and run it, same arguments as without
#
# The results of the builds go to $ASAN_DIR, which is ~/.cache/api_fuzzer_asan by default.
set -eo pipefail
cd "$(dirname "$0")"

directory=${ASAN_DIR:-$HOME/.cache/api_fuzzer_asan}
# Rust and C++ must share one copy of the runtime, so Rust uses the one of GCC.
runtime=$(realpath "$(gcc -print-file-name=libasan.so)")

# Clones a repository at the version of a package that is installed.
download() {
    local url=$1 package=$2 prefix=$3 version
    version=$(dpkg-query -W -f '${Version}' "ros-$ROS_DISTRO-${package//_/-}")
    version=${version%%-*}
    local target=$directory/libraries/src/${url##*/}
    [ -d "$target" ] && return
    git -c advice.detachedHead=false clone --quiet --depth 1 --branch "$prefix$version" "https://github.com/$url" "$target"
}

libraries() {
    mkdir -p "$directory/libraries/src"
    download eProsima/Fast-CDR fastcdr v
    download eProsima/Fast-DDS fastrtps v
    download ros2/rcl rcl
    download ros2/rcl_logging rcl_logging_interface
    download ros2/rcpputils rcpputils
    download ros2/rcutils rcutils
    download ros2/rmw rmw
    download ros2/rmw_dds_common rmw_dds_common
    download ros2/rmw_fastrtps rmw_fastrtps_cpp
    download ros2/rmw_implementation rmw_implementation
    download ros2/rosidl rosidl_runtime_c
    download ros2/rosidl_dynamic_typesupport rosidl_dynamic_typesupport
    download ros2/rosidl_dynamic_typesupport_fastrtps rosidl_dynamic_typesupport_fastrtps
    download ros2/rosidl_typesupport rosidl_typesupport_c
    download ros2/rosidl_typesupport_fastrtps rosidl_typesupport_fastrtps_c

    cd "$directory/libraries"
    git -C src/Fast-DDS submodule update --quiet --init --depth 1 thirdparty/asio

    local flags="-fsanitize=address -fno-omit-frame-pointer -g1 -O1"
    export MAKEFLAGS=-j5 CMAKE_BUILD_PARALLEL_LEVEL=5
    colcon build --parallel-workers 3 \
        --packages-up-to rcl rcl_action rmw_fastrtps_cpp rmw_implementation rcl_logging_spdlog \
        --cmake-args -DBUILD_TESTING=OFF -DCMAKE_BUILD_TYPE=None \
        "-DCMAKE_C_FLAGS=$flags" "-DCMAKE_CXX_FLAGS=$flags" \
        -DCMAKE_SHARED_LINKER_FLAGS=-fsanitize=address -DCMAKE_EXE_LINKER_FLAGS=-fsanitize=address \
        -DTHIRDPARTY_Asio=FORCE
}

if [ "$1" = libraries ]; then
    libraries
    exit
fi

if [ ! -f "$directory/libraries/install/rcl/lib/librcl.so" ]; then
    echo "Run ./asan.sh libraries first" >&2
    exit 1
fi

# The normal build runs the programs, the other one is what gets checked. RUSTC_BOOTSTRAP allows the
# unstable options on a stable compiler.
target=x86_64-unknown-linux-gnu
cargo build
CARGO_TARGET_DIR=$directory/target RUSTC_BOOTSTRAP=1 \
    RUSTFLAGS="-Zsanitizer=address -Zexternal-clangrt -Clink-arg=-lasan -Cforce-frame-pointers=yes" \
    cargo build --target $target

source "$directory/libraries/install/setup.bash"
# The normal build loads the same libraries, and they need the runtime.
export LD_PRELOAD=$runtime ASAN_OPTIONS=detect_leaks=0:detect_odr_violation=0
exec target/debug/api_fuzzer "$@" --executable "$directory/target/$target/debug/api_fuzzer" --sanitizer "$runtime"
