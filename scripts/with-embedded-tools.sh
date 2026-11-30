#!/bin/sh
# Exercise the tool commands dispatched by the belt built from this checkout.
set -eu
cargo build --locked -p belt-ci --bin belt
target=$(cargo metadata --locked --no-deps --format-version 1 | python3 -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')
bin=$(mktemp -d)
trap 'rm -f "$bin/portool" "$bin/fast-worktree"; rmdir "$bin"' EXIT
for tool in portool fast-worktree; do
    ln -s "$target/debug/belt" "$bin/$tool"
    "$bin/$tool" --version
done
PATH="$bin:$PATH" "$@"
