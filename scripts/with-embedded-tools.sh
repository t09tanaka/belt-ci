#!/bin/sh
# Exercise the tool commands dispatched by the belt built from this checkout.
set -eu
bin=$(mktemp -d)
trap 'rm -rf "$bin/probe"; rm -f "$bin/portool" "$bin/fast-worktree" "$bin/task-traffic-controller" "$bin/binaries.json" "$bin/probe.err"; rmdir "$bin"' EXIT
# BELT_NEXTEST_ARCHIVE selects the archive mode only when the archive can be
# used here: it exists and was built at this checkout path (tests embed
# `env!("CARGO_BIN_EXE_*")` and CARGO_TARGET_TMPDIR paths at compile time).
# Otherwise (a Belt attempt has its own workspace path, or no artifact came
# along) fall back to building and running as usual.
archive_mode=
if [ "${1:-}" = "--nextest-workspace" ] && [ -n "${BELT_NEXTEST_ARCHIVE:-}" ]; then
    if [ ! -f "$BELT_NEXTEST_ARCHIVE" ]; then
        echo "with-embedded-tools: build mode (archive $BELT_NEXTEST_ARCHIVE is missing)" >&2
    else
        probe="$bin/probe"
        mkdir "$probe"
        if cargo nextest list --archive-file "$BELT_NEXTEST_ARCHIVE" --extract-to "$probe" \
            --list-type binaries-only --message-format json > "$bin/binaries.json" 2> "$bin/probe.err"; then
            recorded=$(python3 - "$bin/binaries.json" "$probe/target/nextest/cargo-metadata.json" <<'PYTHON'
import json
import sys

target = json.load(open(sys.argv[1]))["rust-build-meta"]["target-directory"]
root = json.load(open(sys.argv[2]))["workspace_root"]
print(root + "\n" + target)
PYTHON
            ) || recorded=
            root=$(printf '%s\n' "$recorded" | sed -n 1p)
            target=$(printf '%s\n' "$recorded" | sed -n 2p)
            if [ -z "$recorded" ]; then
                echo "with-embedded-tools: build mode (cannot read the workspace root recorded in $BELT_NEXTEST_ARCHIVE)" >&2
            elif [ "$root" = "$PWD" ] && [ "$target" = "$PWD/target" ]; then
                archive_mode=1
                echo "with-embedded-tools: archive mode ($BELT_NEXTEST_ARCHIVE was built at $PWD)" >&2
            else
                echo "with-embedded-tools: build mode (archive was built at $root, this checkout is $PWD)" >&2
            fi
        else
            echo "with-embedded-tools: build mode (cannot read archive $BELT_NEXTEST_ARCHIVE: $(tail -c 300 "$bin/probe.err" | tr '\n' ' '))" >&2
        fi
        rm -rf "$probe" "$bin/probe.err"
    fi
fi
if [ -n "$archive_mode" ]; then
    shift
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
