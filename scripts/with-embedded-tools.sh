#!/bin/sh
# Exercise the tool commands dispatched by the belt built from this checkout.
set -eu
bin=$(mktemp -d)
trap 'rm -f "$bin/portool" "$bin/fast-worktree" "$bin/task-traffic-controller" "$bin/binaries.json"; rmdir "$bin"' EXIT
if [ "${1:-}" = "--nextest-workspace" ] && [ -n "${BELT_NEXTEST_ARCHIVE:-}" ]; then
    shift
    # Run from a `cargo nextest archive` built by an earlier CI job. Tests embed
    # `env!("CARGO_BIN_EXE_*")` and CARGO_TARGET_TMPDIR paths at compile time, so
    # the archive is extracted at the absolute path it was built at
    # (`$PWD/target`); CI builds and runs in the same checkout path.
    metadata="$bin/binaries.json"
    cargo nextest list --archive-file "$BELT_NEXTEST_ARCHIVE" --extract-to "$PWD" --extract-overwrite \
        --list-type binaries-only --message-format json > "$metadata"
    belt=$(python3 - "$metadata" "$PWD/target" <<'PYTHON'
import json
from pathlib import Path
import sys

build = json.loads(Path(sys.argv[1]).read_text())["rust-build-meta"]
paths = [item["path"] for items in build["non-test-binaries"].values()
         for item in items if item["kind"] == "bin-exe" and item["name"] == "belt"]
if len(paths) != 1:
    sys.exit(f"expected one belt executable in the archive, found {paths}")
print(Path(sys.argv[2]) / paths[0])
PYTHON
    )
    [ -x "$belt" ] || { echo "belt executable missing after extraction: $belt" >&2; exit 1; }
    # cargo creates this directory while building; the archive does not carry it.
    mkdir -p "$PWD/target/tmp"
    set -- cargo nextest run --archive-file "$BELT_NEXTEST_ARCHIVE" --extract-to "$PWD" --extract-overwrite "$@"
elif [ "${1:-}" = "--nextest-workspace" ]; then
    shift
    # Workspace integration tests build the real belt executable alongside the
    # test binaries. Use that build for both the tool commands and the test run.
    metadata="$bin/binaries.json"
    cargo nextest list --locked --workspace --all-targets --list-type binaries-only --message-format json > "$metadata"
    belt=$(python3 - "$metadata" <<'PYTHON'
import json
from pathlib import Path
import sys

build = json.loads(Path(sys.argv[1]).read_text())["rust-build-meta"]
paths = [item["path"] for items in build["non-test-binaries"].values()
         for item in items if item["kind"] == "bin-exe" and item["name"] == "belt"]
if len(paths) != 1:
    sys.exit(f"expected one belt executable in the workspace build, found {paths}")
print(Path(build["target-directory"]) / paths[0])
PYTHON
    )
    set -- cargo nextest run --binaries-metadata "$metadata" "$@"
else
    cargo build --locked -p belt-ci --bin belt
    target=$(cargo metadata --locked --no-deps --format-version 1 | python3 -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')
    belt="$target/debug/belt"
fi
for tool in portool fast-worktree task-traffic-controller; do
    ln -s "$belt" "$bin/$tool"
    "$bin/$tool" --version
done
BELT_TEST_EMBEDDED_TOOLS="$bin" PATH="$bin:$PATH" "$@"
