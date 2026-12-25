#!/bin/sh
# Cross-compile relayd and relay-worker for x86_64 Linux from a Mac, using zig
# as the C compiler and linker.
#
# Needs zig on PATH and the Rust target:
#   rustup target add x86_64-unknown-linux-gnu
#
# On Linux itself you do not need this: run plain `cargo build --release`.
# These settings live here, not in .cargo/config.toml, because Cargo applies a
# [target.x86_64-unknown-linux-gnu] section to native x86_64 Linux builds too.
#
# Extra arguments go to cargo, for example: --bin relay-worker
# Output: target/x86_64-unknown-linux-gnu/release/
set -eu

here=$(cd "$(dirname "$0")" && pwd)
PATH="$here/bin:$PATH"
export PATH

target=x86_64-unknown-linux-gnu
export CC_x86_64_unknown_linux_gnu=x86_64-linux-gnu-gcc
export CXX_x86_64_unknown_linux_gnu=x86_64-linux-gnu-g++
export AR_x86_64_unknown_linux_gnu="zig ar"

cd "$here/../.."
exec cargo build --release --target "$target" \
  --config "target.$target.linker=\"zigcc-x86_64-linux-gnu\"" \
  "$@"
