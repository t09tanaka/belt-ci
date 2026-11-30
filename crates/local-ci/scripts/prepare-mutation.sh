#!/usr/bin/env bash
set -euo pipefail
if ! cargo-schemata --version 2>/dev/null | grep -Fxq 'cargo-schemata 0.8.0'; then
  cargo install cargo-schemata --locked --version 0.8.0 --force
fi
cargo-schemata --version | grep -Fx 'cargo-schemata 0.8.0'
exec "$(dirname "$0")/mutation-targets-check.sh" "$@"
