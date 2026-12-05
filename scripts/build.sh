#!/usr/bin/env sh
# Builds all modules (core library, micro-integration, test harness) and runs the unit tests.
set -e
cd "$(dirname "$0")/.."
mvn -B clean install "$@"
