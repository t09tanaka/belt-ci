#!/usr/bin/env python3
"""Fold per-PR changelog fragments into CHANGELOG.md, or validate them.

Each changelog (the root one and each crate's) has a `changelog.d/` directory
beside it. A PR adds `changelog.d/<slug>.md` instead of editing CHANGELOG.md,
so PRs do not conflict in the `## [Unreleased]` section.

  changelog-fragments.py --check
      Validate every fragment (exit 1 on a problem).
  changelog-fragments.py fold [--changelog PATH ...] [--release VERSION [--date YYYY-MM-DD]]
      Fold the fragments next to each changelog into its `## [Unreleased]`
      section and delete them. With --release, the folded entries go under a
      new `## [VERSION] - DATE` heading below an empty `## [Unreleased]`.
      Without --changelog, every changelog that has fragments is folded.
"""
import argparse
import datetime
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parent.parent
SECTIONS = ["Added", "Changed", "Deprecated", "Removed", "Fixed", "Security"]
CHANGELOGS = [
    "CHANGELOG.md",
    "crates/fast-worktree/CHANGELOG.md",
    "crates/local-ci/CHANGELOG.md",
    "crates/portool/CHANGELOG.md",
    "crates/task-traffic-controller/CHANGELOG.md",
]
HEADING = re.compile(r"^### (.*?)\s*$")


def fragments(changelog):
    d = changelog.parent / "changelog.d"
    if not d.is_dir():
        return []
    return sorted(p for p in d.glob("*.md") if p.name != "README.md")


def parse_fragment(path):
    """Return ([(section, [lines])], [errors])."""
    errors = []
    parsed = []
    cur = None
    text = path.read_text(encoding="utf-8")
    if not text.strip():
        return [], [f"{path}: empty fragment"]
    for line in text.splitlines():
        m = HEADING.match(line)
        if m:
            if m.group(1) not in SECTIONS:
                errors.append(f"{path}: unknown section '### {m.group(1)}' (use one of {', '.join(SECTIONS)})")
            cur = (m.group(1), [])
            parsed.append(cur)
        elif line.startswith("## ") or line.startswith("# "):
            errors.append(f"{path}: only '### <Section>' headings are allowed: {line!r}")
        elif cur is None:
            if line.strip():
                errors.append(f"{path}: text before the first '### <Section>' heading")
        else:
            cur[1].append(line)
    if not parsed:
        errors.append(f"{path}: no '### <Section>' heading")
    for name, lines in parsed:
        if not any(l.strip() for l in lines):
            errors.append(f"{path}: section '### {name}' has no entries")
    return parsed, errors


def check(changelogs):
    errors = []
    for cl in changelogs:
        if not cl.exists():
            errors.append(f"{cl}: missing")
        for frag in fragments(cl):
            errors += parse_fragment(frag)[1]
    return errors


def trim(lines):
    while lines and not lines[0].strip():
        lines = lines[1:]
    while lines and not lines[-1].strip():
        lines = lines[:-1]
    return lines


def collect(frags):
    """Merge fragments (sorted by name) into {section: [lines]}."""
    merged = {}
    for frag in frags:
        parsed, errors = parse_fragment(frag)
        if errors:
            raise SystemExit("\n".join(errors))
        for name, lines in parsed:
            merged.setdefault(name, []).append(trim(lines))
    return merged


def fold_text(text, merged, release=None, date=None):
    lines = text.split("\n")
    try:
        start = lines.index("## [Unreleased]")
    except ValueError:
        raise SystemExit("no '## [Unreleased]' heading")
    end = next((i for i in range(start + 1, len(lines)) if lines[i].startswith("## ")), len(lines))
    body = lines[start + 1:end]
    # existing sections of the Unreleased block, in order
    existing = []
    for line in body:
        m = HEADING.match(line)
        if m:
            existing.append([m.group(1), []])
        elif existing:
            existing[-1][1].append(line)
    blocks = [[n, trim(ls)] for n, ls in existing]
    for name in SECTIONS:
        if name not in merged:
            continue
        add = []
        for entry in merged[name]:
            add += entry + [""]
        add = trim(add)
        target = next((b for b in reversed(blocks) if b[0] == name), None)
        if target:
            target[1] = trim(target[1] + [""] + add) if target[1] else add
        else:
            pos = next(
                (i for i, b in enumerate(blocks) if b[0] in SECTIONS and SECTIONS.index(b[0]) > SECTIONS.index(name)),
                len(blocks),
            )
            blocks.insert(pos, [name, add])
    out = []
    for name, ls in blocks:
        out += [f"### {name}", ""] + ls + [""]
    if release:
        heading = f"## [{release}] - {date}"
        new = ["## [Unreleased]", "", heading, ""] + out
    else:
        new = ["## [Unreleased]", ""] + out
    return "\n".join(lines[:start] + new + lines[end:])


def fold(changelog, release=None, date=None):
    frags = fragments(changelog)
    if not frags:
        return False
    merged = collect(frags)
    new = fold_text(changelog.read_text(encoding="utf-8"), merged, release, date)
    changelog.write_text(new, encoding="utf-8")
    for f in frags:
        f.unlink()
    return True


def main(argv):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--check", action="store_true", help="validate fragments and exit")
    sub = ap.add_subparsers(dest="cmd")
    f = sub.add_parser("fold")
    f.add_argument("--changelog", action="append", type=Path)
    f.add_argument("--release")
    f.add_argument("--date", default=datetime.date.today().isoformat())
    args = ap.parse_args(argv)
    if args.check:
        errors = check([ROOT / c for c in CHANGELOGS])
        for e in errors:
            print(e, file=sys.stderr)
        return 1 if errors else 0
    if args.cmd != "fold":
        ap.error("use --check or fold")
    targets = args.changelog or [ROOT / c for c in CHANGELOGS]
    for cl in targets:
        if fold(cl.resolve(), args.release, args.date):
            print(f"folded {cl}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
