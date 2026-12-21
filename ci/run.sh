#!/usr/bin/env bash
# Sequential on a developer laptop. The hosted jobs use separate machines.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p var/ci
run() {
  echo "Running $1"
  make "$1" 2>&1 | tee "var/ci/$1.log"
}
run ci-check
run ci-compile
trap 'if [[ -f var/store.env ]]; then make down; fi' EXIT
run ci-local
run ci-integration
run ice-restart-check
run ci-distributed
run ci-package
