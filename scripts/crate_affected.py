#!/usr/bin/env python3
"""Decide whether a change can affect a workspace member crate.

Usage: scripts/crate_affected.py <crate> [--base <rev>] [--head <rev>]

The member workflows (.github/workflows/<crate>.yml) run this in a cheap first
job and skip their other jobs only when it prints `affected=false`. A release
of belt-ci bumps its version in the root Cargo.toml and Cargo.lock, which the
paths filters of every member workflow match; nothing a member builds changed,
yet each would take a scarce macOS runner.

The decision is conservative: anything unexpected (no base, a failing git or
cargo command, an unknown file) means affected=true.

- Not a pull request (push, workflow_dispatch), or no base revision: affected.
- A changed file under crates/<crate>/, rust-toolchain*, .cargo/**,
  clippy.toml, rustfmt.toml, .rustfmt.toml, the crate's own workflow or this
  script: affected.
- Otherwise, when Cargo.toml or Cargo.lock changed: affected unless, between
  base and head, both are identical:
  (a) the crate's resolved dependency graph (normal, build and dev edges, for
      every target, with versions, sources and enabled features, with default
      and with all features), from `cargo tree --locked`;
  (b) the root Cargo.toml with the tables that only belt-ci's own package
      reads removed ([package] except edition and resolver, its dependency
      tables, targets, features and lints). [workspace] (members, package, dependencies, lints, metadata),
      [profile], [patch], [replace] and anything else stay in the comparison.
- No changed file matches the above: not affected.

The result goes to stdout and, when set, to $GITHUB_OUTPUT as `affected=...`.
"""

from __future__ import annotations

import argparse
import fnmatch
import os
import shutil
import subprocess
import sys
import tempfile
import tomllib

SCRIPT_PATH = "scripts/crate_affected.py"

# Files every member build reads (the paths filters of the member workflows
# list the same ones, plus Cargo.toml and Cargo.lock, which are compared).
SHARED_PATTERNS = [
    "rust-toolchain*",
    ".cargo/*",
    "clippy.toml",
    "rustfmt.toml",
    ".rustfmt.toml",
]

# Top-level keys of the root Cargo.toml that belong to belt-ci's own package
# and are not inherited by any member.
ROOT_PACKAGE_ONLY_KEYS = {
    "package",
    "lib",
    "bin",
    "test",
    "bench",
    "example",
    "dependencies",
    "dev-dependencies",
    "build-dependencies",
    "target",
    "features",
    "badges",
    "lints",
}

TREE_VARIANTS = [[], ["--all-features"]]


class Undecidable(Exception):
    pass


def run(cmd: list[str], cwd: str) -> str:
    proc = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True)
    if proc.returncode != 0:
        raise Undecidable(f"`{' '.join(cmd)}` failed ({proc.returncode}): {proc.stderr.strip()[-2000:]}")
    return proc.stdout


def changed_files(root: str, base: str, head: str) -> list[str]:
    out = run(["git", "diff", "--name-only", "--no-renames", "-z", base, head], root)
    return [p for p in out.split("\0") if p]


def matches_shared(path: str) -> bool:
    return any(fnmatch.fnmatchcase(path, pat) for pat in SHARED_PATTERNS)


# Keys of the root [package] that reach every member: the root package's edition
# picks the workspace's default resolver.
ROOT_PACKAGE_WORKSPACE_KEYS = {"edition", "resolver"}


def workspace_part(manifest_text: str) -> dict:
    doc = tomllib.loads(manifest_text)
    part = {k: v for k, v in doc.items() if k not in ROOT_PACKAGE_ONLY_KEYS}
    package = doc.get("package", {})
    part["<package>"] = {k: v for k, v in package.items() if k in ROOT_PACKAGE_WORKSPACE_KEYS}
    return part


def dependency_graph(workdir: str, crate: str) -> list[str]:
    lines: list[str] = []
    prefix = os.path.realpath(workdir)
    for extra in TREE_VARIANTS:
        out = run(
            [
                "cargo", "tree", "--locked", "-p", crate,
                "-e", "normal,build,dev", "--target", "all",
                "--prefix", "none", "-f", "{p} {f}", *extra,
            ],
            workdir,
        )
        # Path packages print their absolute directory; base and head live in
        # different checkouts.
        out = out.replace(prefix, "<ws>").replace(workdir, "<ws>")
        variant = " ".join(extra) or "default"
        lines.extend(f"[{variant}] {line}" for line in sorted(set(out.splitlines())))
    return lines


def checkout(root: str, rev: str, dest: str) -> None:
    run(["git", "worktree", "add", "--detach", "--quiet", dest, rev], root)


def first_diff(a: list[str], b: list[str]) -> str:
    sa, sb = set(a), set(b)
    gone = sorted(sa - sb)[:3]
    new = sorted(sb - sa)[:3]
    return f"removed {gone} added {new}"


def decide(crate: str, base: str | None, head: str, event: str, root: str) -> tuple[bool, str]:
    if event and event != "pull_request":
        return True, f"rule: event `{event}` is not a pull request"
    if not base:
        return True, "rule: no base revision"
    crate_dir = f"crates/{crate}/"
    own = {f".github/workflows/{crate}.yml", SCRIPT_PATH}
    files = changed_files(root, base, head)
    for path in files:
        if path.startswith(crate_dir):
            return True, f"rule: crate directory changed ({path})"
        if path in own:
            return True, f"rule: own workflow or decision script changed ({path})"
        if matches_shared(path):
            return True, f"rule: shared build file changed ({path})"
    manifest_changes = [p for p in files if p in ("Cargo.toml", "Cargo.lock")]
    if not manifest_changes:
        return False, "rule: no file the crate builds from changed"

    base_toml = run(["git", "show", f"{base}:Cargo.toml"], root)
    head_toml = run(["git", "show", f"{head}:Cargo.toml"], root)
    if workspace_part(base_toml) != workspace_part(head_toml):
        return True, "rule: root Cargo.toml changed outside belt-ci's own package tables"

    tmp = tempfile.mkdtemp(prefix=f"crate-affected-{crate}-")
    trees = {}
    try:
        for name, rev in (("base", base), ("head", head)):
            dest = os.path.join(tmp, name)
            checkout(root, rev, dest)
            trees[name] = dependency_graph(dest, crate)
    finally:
        for name in ("base", "head"):
            dest = os.path.join(tmp, name)
            if os.path.isdir(dest):
                subprocess.run(["git", "worktree", "remove", "--force", dest], cwd=root, capture_output=True)
        shutil.rmtree(tmp, ignore_errors=True)
    if trees["base"] != trees["head"]:
        return True, f"rule: resolved dependency graph changed: {first_diff(trees['base'], trees['head'])}"
    return False, (
        f"rule: only {', '.join(manifest_changes)} changed; the root manifest outside "
        f"belt-ci's package tables and {crate}'s resolved dependency graph "
        f"({len(trees['head'])} lines) are identical"
    )


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("crate")
    ap.add_argument("--base", default=os.environ.get("BASE_SHA") or None)
    ap.add_argument("--head", default="HEAD")
    ap.add_argument("--event", default=os.environ.get("GITHUB_EVENT_NAME", ""))
    args = ap.parse_args()
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    try:
        affected, reason = decide(args.crate, args.base, args.head, args.event, root)
    except Exception as exc:  # anything unexpected runs the gates
        affected, reason = True, f"rule: could not decide ({exc})"
    value = "true" if affected else "false"
    print(f"{args.crate}: affected={value} ({reason})")
    out = os.environ.get("GITHUB_OUTPUT")
    if out:
        with open(out, "a", encoding="utf-8") as fh:
            fh.write(f"affected={value}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
