#!/usr/bin/env sh
# Runs the test harness.  Usage:  scripts/harness.sh <mode> [--harness.x=y ...]
#   modes: validate | provision | samples | load | cleanup
# Examples:
#   scripts/harness.sh validate
#   scripts/harness.sh samples
#   scripts/harness.sh load --harness.load.rate=1000 --harness.load.duration=60s
set -e
cd "$(dirname "$0")/.."
MODE="${1:-load}"
[ $# -gt 0 ] && shift
exec java ${JAVA_OPTS} -jar payload-filter-test-harness/target/payload-filter-test-harness-1.0.0-SNAPSHOT.jar --harness.mode="$MODE" "$@"
