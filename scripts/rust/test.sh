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

cargo_test="cargo test"
for package in deployer-cluster grpc agents rest io-engine-tests shutdown csi-driver; do
    cargo_test="$cargo_test -p $package"
done

$cargo_test ${OPTS} -- ${ARGS} --test-threads=1
