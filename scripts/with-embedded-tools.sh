#!/bin/sh
# Exercise the tool commands dispatched by the belt built from this checkout.
set -eu
bin=$(mktemp -d)
trap 'rm -rf "$bin/probe" "$bin/real"; rm -f "$bin/portool" "$bin/fast-worktree" "$bin/task-traffic-controller" "$bin/binaries.json" "$bin/probe.err"; rmdir "$bin"' EXIT
# BELT_NEXTEST_ARCHIVE selects the archive mode only when the archive can be
# used here: it exists and was built at this checkout path (tests embed
# `env!("CARGO_BIN_EXE_*")` and CARGO_TARGET_TMPDIR paths at compile time).
# Otherwise (a Belt attempt has its own workspace path, or no artifact came
# along) fall back to building and running as usual.
archive_mode=
probe_full=
# Put the archive's belt (for the tools) where the test run's extraction writes
# it again. Called in a condition, where `set -e` does not apply.
take_belt() {
    belt_path=$(python3 - "$bin/binaries.json" <<'PYTHON'
import json
from pathlib import Path
import sys

build = json.loads(Path(sys.argv[1]).read_text())["rust-build-meta"]
paths = [item["path"] for items in build["non-test-binaries"].values()
         for item in items if item["kind"] == "bin-exe" and item["name"] == "belt"]
if len(paths) != 1:
    sys.exit(f"expected one belt executable in the archive, found {paths}")
print(paths[0])
PYTHON
    ) || return 1
    belt="$PWD/target/$belt_path"
    rm -f "$belt"
    if [ -n "$probe_full" ]; then
        mkdir -p "$(dirname "$belt")" && cp -p "$probe/target/$belt_path" "$belt" || return 1
    else
        zstd -dcq -- "$BELT_NEXTEST_ARCHIVE" 2>> "$bin/probe.err" \
            | tar -xf - -C "$PWD" "target/$belt_path" 2>> "$bin/probe.err" || { rm -f "$belt"; return 1; }
    fi
    [ -x "$belt" ]
}
if [ "${1:-}" = "--nextest-workspace" ] && [ -n "${BELT_NEXTEST_ARCHIVE:-}" ]; then
    if [ ! -f "$BELT_NEXTEST_ARCHIVE" ]; then
        echo "with-embedded-tools: build mode (archive $BELT_NEXTEST_ARCHIVE is missing)" >&2
    else
        probe="$bin/probe"
        mkdir "$probe"
        # With zstd, the two metadata files (and below, the belt executable)
        # are taken out of the stream and nothing else is written: the test
        # run's own extraction is the only one of the whole archive. tar still
        # reads the stream to its end. Without zstd, nextest extracts the
        # whole archive here.
        if command -v zstd > /dev/null 2>&1; then
            zstd -dcq -- "$BELT_NEXTEST_ARCHIVE" 2> "$bin/probe.err" \
                | tar -xf - -C "$probe" target/nextest/binaries-metadata.json target/nextest/cargo-metadata.json 2>> "$bin/probe.err" || true
        else
            probe_full=1
            cargo nextest list --archive-file "$BELT_NEXTEST_ARCHIVE" --extract-to "$probe" \
                --list-type binaries-only --message-format json > /dev/null 2> "$bin/probe.err" || rm -rf "$probe/target"
        fi
        # No pipefail in sh: the extracted files, not the exit status, show
        # whether the archive could be read.
        if [ -s "$probe/target/nextest/binaries-metadata.json" ] && [ -s "$probe/target/nextest/cargo-metadata.json" ]; then
            cp "$probe/target/nextest/binaries-metadata.json" "$bin/binaries.json"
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
                if take_belt; then
                    archive_mode=1
                    echo "with-embedded-tools: archive mode ($BELT_NEXTEST_ARCHIVE was built at $PWD)" >&2
                else
                    echo "with-embedded-tools: build mode (cannot take belt out of $BELT_NEXTEST_ARCHIVE: $(tail -c 300 "$bin/probe.err" | tr '\n' ' '))" >&2
                fi
            else
                echo "with-embedded-tools: build mode (archive was built at $root, this checkout is $PWD)" >&2
            fi
        else
            echo "with-embedded-tools: build mode (cannot read archive $BELT_NEXTEST_ARCHIVE: $(tail -c 300 "$bin/probe.err" | tr '\n' ' '))" >&2
        fi
        rm -rf "$probe"
        rm -f "$bin/probe.err"
    fi
fi
if [ -n "$archive_mode" ]; then
    shift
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
elif [ "${BELT_EMBEDDED_TOOLS_BUILD:-}" = llvm-cov ]; then
    # The command is a `cargo llvm-cov` run of tests that build belt: the tools
    # run that instrumented belt instead of a second, plain build of the whole
    # workspace. The run builds it before any test starts, so the tools are
    # checked after the run. Each tool (and what it starts) writes its profile
    # to /dev/null: what the tests run directly is measured, as with a plain
    # belt, and nothing a tool runs is added.
    target=$(cargo metadata --locked --no-deps --format-version 1 | python3 -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')
    belt="${CARGO_LLVM_COV_TARGET_DIR:-$target/llvm-cov-target}/debug/belt"
    mkdir "$bin/real"
    for tool in portool fast-worktree task-traffic-controller; do
        ln -s "$belt" "$bin/real/$tool"
        printf '#!/bin/sh\nLLVM_PROFILE_FILE=/dev/null exec "%s" "$@"\n' "$bin/real/$tool" > "$bin/$tool"
        chmod +x "$bin/$tool"
    done
    BELT_TEST_EMBEDDED_TOOLS="$bin" PATH="$bin:$PATH" "$@"
    for tool in portool fast-worktree task-traffic-controller; do
        "$bin/$tool" --version
    done
    exit 0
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
