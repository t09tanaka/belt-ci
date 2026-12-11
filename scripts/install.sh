#!/bin/sh
# Install belt from a GitHub Release of t09tanaka/belt-ci:
#
#   curl -fsSL https://raw.githubusercontent.com/t09tanaka/belt-ci/main/scripts/install.sh | sh
#
#   BELT_VERSION      the release to install, vX.Y.Z (default: the newest belt release)
#   BELT_INSTALL_DIR  where belt goes (default: ~/.local/bin)
#
# The archive is checked against its .sha256 before anything is unpacked, and
# belt is moved into place with one rename. The .sha256 comes from the same
# release, so it shows the download is intact, not who built it; for that,
# check the build provenance:
#
#   gh attestation verify belt-vX.Y.Z-<target>.tar.gz --repo t09tanaka/belt-ci
#
# Everything runs inside main, called on the last line, so a download cut short
# by the pipe runs nothing.

set -eu

REPO=t09tanaka/belt-ci

say() {
  printf 'belt-install: %s\n' "$*" >&2
}

die() {
  say "error: $*"
  exit 1
}

need() {
  command -v "$1" >/dev/null 2>&1 || die "$1 is required"
}

# The Rust target triple of this machine's release archive.
target() {
  os=$(uname -s)
  arch=$(uname -m)
  case "$os" in
    Darwin) os=apple-darwin ;;
    Linux) os=unknown-linux-gnu ;;
    *) die "unsupported OS: $os (belt is built for macOS and Linux)" ;;
  esac
  case "$arch" in
    arm64 | aarch64) arch=aarch64 ;;
    x86_64 | amd64) arch=x86_64 ;;
    *) die "unsupported architecture: $arch (belt is built for arm64 and x86_64)" ;;
  esac
  # A shell under Rosetta reports x86_64 on Apple silicon: take the native build.
  if [ "$os" = apple-darwin ] && [ "$arch" = x86_64 ] && command -v sysctl >/dev/null 2>&1 &&
    [ "$(sysctl -n hw.optional.arm64 2>/dev/null || true)" = 1 ]; then
    arch=aarch64
  fi
  printf '%s-%s\n' "$arch" "$os"
}

# Download $1 into $2, at most 256 MiB.
fetch() {
  curl --fail --silent --show-error --location --proto '=https' --tlsv1.2 \
    --retry 3 --connect-timeout 15 --max-time 600 --max-filesize 268435456 \
    --output "$2" "$1"
}

# The newest published vX.Y.Z release that carries the archive of $2: the
# crates of the workspace release under their own prefixes (portool-v...),
# drafts and pre-releases are skipped, and so is a release whose archives are
# still being built. $1 receives the release listing.
latest() {
  fetch "https://api.github.com/repos/$REPO/releases?per_page=100" "$1" ||
    die "could not list the releases of $REPO; set BELT_VERSION=vX.Y.Z"
  # One key per line, whether the API indents its JSON or not. A release's
  # tag_name comes before its draft and prerelease flags.
  # (\133 and \135 are [ and ], which tr would read as a class.)
  # shellcheck disable=SC2020 # one character for another, on purpose
  tags=$(tr ',{}\133\135' '\n\n\n\n\n' <"$1" | awk '
    /"tag_name"[[:space:]]*:/ {
      tag = $0
      sub(/^[^:]*:[[:space:]]*"/, "", tag)
      sub(/".*$/, "", tag)
      keep[tag] = 1
      next
    }
    /"(draft|prerelease)"[[:space:]]*:[[:space:]]*true/ { drop[tag] = 1 }
    END { for (t in keep) if (!(t in drop)) print t }
  ' | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' | sort -t . -k 1.2,1nr -k 2,2nr -k 3,3nr) || true
  for tag in $tags; do
    # Asset names hold their tag: this one is in that release.
    if grep -qF "\"belt-$tag-$2.tar.gz.sha256\"" "$1"; then
      printf '%s\n' "$tag"
      return 0
    fi
  done
}

sha256() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | cut -d ' ' -f 1
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$1" | cut -d ' ' -f 1
  else
    die "sha256sum or shasum is required"
  fi
}

# The digest a .sha256 file ($1) gives for the archive $2: one line,
# `<hex>  <name>` (or `<hex>` alone).
expected_digest() {
  sums=$1
  archive_name=$2
  [ "$(wc -l <"$sums" | tr -d ' ')" -le 1 ] || die "$archive_name.sha256 has more than one line"
  set -f
  # shellcheck disable=SC2046 # split the line into its fields
  set -- $(cat "$sums")
  set +f
  case $# in
    1) ;;
    2) [ "${2#\*}" = "$archive_name" ] || die "$archive_name.sha256 is for ${2#\*}, not $archive_name" ;;
    *) die "$archive_name.sha256 is not '<sha256>  <name>'" ;;
  esac
  case "$1" in
    *[!0-9a-fA-F]*) die "$archive_name.sha256 does not hold a SHA-256 digest" ;;
  esac
  [ "${#1}" -eq 64 ] || die "$archive_name.sha256 does not hold a SHA-256 digest"
  printf '%s\n' "$1" | tr 'A-F' 'a-f'
}

main() {
  need curl
  need tar
  need uname
  need mktemp

  triple=$(target)
  dir=${BELT_INSTALL_DIR:-${HOME:?HOME is not set}/.local/bin}
  mkdir -p "$dir"
  [ ! -d "$dir/belt" ] || die "$dir/belt is a directory"
  # The download stays next to its destination, so the last step is a rename.
  tmp=$(mktemp -d "$dir/.belt-install.XXXXXX") || die "cannot write to $dir"
  trap 'rm -rf "$tmp"' EXIT
  trap 'exit 1' HUP INT TERM

  version=${BELT_VERSION:-}
  if [ -z "$version" ]; then
    version=$(latest "$tmp/releases.json" "$triple")
    [ -n "$version" ] || die "no belt release (vX.Y.Z) with $triple archives found in $REPO"
  fi
  case "$version" in
    v*) ;;
    *) version="v$version" ;;
  esac
  printf '%s\n' "$version" | grep -Eq '^v[0-9]+\.[0-9]+\.[0-9]+$' ||
    die "BELT_VERSION must be vX.Y.Z, not $version"

  archive="belt-$version-$triple.tar.gz"
  base="https://github.com/$REPO/releases/download/$version"
  say "downloading $archive"
  fetch "$base/$archive" "$tmp/$archive" ||
    die "release $version has no $archive (it may still be building; BELT_VERSION picks another release)"
  fetch "$base/$archive.sha256" "$tmp/$archive.sha256" ||
    die "release $version has no $archive.sha256"

  expected=$(expected_digest "$tmp/$archive.sha256" "$archive")
  actual=$(sha256 "$tmp/$archive")
  [ "$actual" = "$expected" ] ||
    die "checksum mismatch for $archive: expected $expected, got $actual; nothing was installed"

  entries=$(tar -tzf "$tmp/$archive") || die "$archive is not a gzip tar archive"
  [ "$entries" = belt ] || die "$archive holds more than the belt executable; nothing was installed"
  mkdir "$tmp/unpacked"
  tar -xzf "$tmp/$archive" -C "$tmp/unpacked" belt
  [ -f "$tmp/unpacked/belt" ] && [ ! -L "$tmp/unpacked/belt" ] ||
    die "belt in $archive is not a regular file; nothing was installed"
  chmod 755 "$tmp/unpacked/belt"
  ran=$("$tmp/unpacked/belt" --version 2>/dev/null) ||
    die "the downloaded belt does not run on this machine; nothing was installed"
  [ "$ran" = "belt ${version#v}" ] ||
    die "the downloaded belt reports '$ran', not 'belt ${version#v}'; nothing was installed"

  mv -f "$tmp/unpacked/belt" "$dir/belt"
  say "installed belt ${version#v} to $dir/belt"
  case ":${PATH:-}:" in
    *":$dir:"*) ;;
    *) say "$dir is not on PATH; add it with: export PATH=\"$dir:\$PATH\"" ;;
  esac
}

main "$@"
