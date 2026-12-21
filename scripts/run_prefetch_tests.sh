#!/usr/bin/env bash
# Builds and runs the prefetch scheduling tests (test/cpp/prefetch_test.cpp). They need a C++17 compiler only: no
# DuckDB, libssh2 or SSH server. Usage: scripts/run_prefetch_tests.sh [extra compiler flags, e.g. -fsanitize=thread]
set -euo pipefail

cd "$(dirname "$0")/.."
out="${TMPDIR:-/tmp}/sshfs_prefetch_test.$$"
trap 'rm -f "$out"' EXIT

${CXX:-c++} -std=c++17 -O1 -g -Wall -Wextra -pthread -Isrc/include "$@" \
  src/sshfs_prefetch.cpp test/cpp/prefetch_test.cpp -o "$out"
"$out"
