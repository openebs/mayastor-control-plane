#!/usr/bin/env bash

SCRIPT_DIR="$(dirname "$0")"
ROOT_DIR="$(realpath "$SCRIPT_DIR/../..")"
CI_REPORT="$ROOT_DIR/ci-report"
# Failed deployer cluster tests dump their logs alongside this, see deployer's ComposeTestNt.
# Must be absolute, as cargo runs each test binary from its package directory.
export FAILED_DOCKER_LOGS="$CI_REPORT/docker-logs.txt"

ARGS=""
OPTS=""
DO_ARGS=
while [ "$#" -gt 0 ]; do
  case $1 in
    --)
      DO_ARGS="y"
      shift;;
    *)
      if [ "$DO_ARGS" == "y" ]; then
        ARGS="$ARGS $1"
      else
        OPTS="$OPTS $1"
      fi
      shift;;
  esac
done

cleanup_handler() {
  ERROR=$?
  RUST_LOG="error" "$SCRIPT_DIR"/deployer-cleanup.sh || true
  if [ $ERROR != 0 ]; then exit $ERROR; fi
}

cleanup_handler >/dev/null
trap cleanup_handler INT QUIT TERM HUP EXIT

set -euxo pipefail

if [ "$OPTS" != " --no-run" ]; then
  if ! "$SCRIPT_DIR"/../../utils/dependencies/scripts/nvme-conf.sh --check; then
    echo "Warning: nvme configuration may not be valid, this can cause some test issues"
    exit 1
  fi
fi

# build test dependencies
cargo build --bins

# The utils/dependencies submodule's crates are workspace members as path
# dependencies, so --workspace picks them up; their tests belong to that repo.
excludes=$(cargo metadata --no-deps --format-version 1 \
  | jq -r '.packages[] | select(.manifest_path | contains("/utils/dependencies/")) | "--exclude \(.name)"')

# Tests which start containers live in a `deployer` module: their clusters share
# container names, networks and host ports, so they run one at a time, and the rest
# run in parallel first.
# libtest ORs its name filters, so a filter given in ARGS cannot narrow the serial
# run to deployer tests: with ARGS, everything runs one at a time, as before.
# shellcheck disable=SC2086
if [ -z "$ARGS" ]; then
  cargo test --workspace ${excludes} ${OPTS} -- --skip deployer::
  cargo test --workspace ${excludes} --lib --bins --tests ${OPTS} -- deployer:: --test-threads=1
else
  cargo test --workspace ${excludes} ${OPTS} -- ${ARGS} --test-threads=1
fi
