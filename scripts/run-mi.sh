#!/usr/bin/env sh
# Starts the Payload Filter Micro-Integration from the project root, so that Spring Boot picks up
# ./config/application.yml (which imports ./config/solace-broker.yml and ./config/payload-filter-flows.yml).
# Extra arguments are passed through, e.g.  scripts/run-mi.sh --logging.level.payload-filter.decisions=DEBUG
set -e
cd "$(dirname "$0")/.."
exec java ${JAVA_OPTS} -jar payload-filter-micro-integration/target/payload-filter-micro-integration-1.0.0-SNAPSHOT.jar "$@"
