#!/usr/bin/env python3
"""Offline tests of scripts/install.sh.

`curl` and `uname` are replaced by stubs on PATH: the stub curl serves
https://<host>/<path> from a fixture directory (exit 22, as `curl --fail`, when
the file is missing) and the stub uname answers what the test asks. The
script runs under `sh` (dash on Debian and Ubuntu), or the shell named by
INSTALL_TEST_SH.
"""
import io
import os
from pathlib import Path
import hashlib
import json
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts/install.sh"
SHELL = os.environ.get("INSTALL_TEST_SH", "sh")
DOWNLOAD = "github.com/t09tanaka/belt-ci/releases/download"
API = "api.github.com/repos/t09tanaka/belt-ci/releases"

CURL = r"""#!/bin/sh
out= url=
while [ $# -gt 0 ]; do
  case "$1" in
    --output) out=$2; shift ;;
    --proto | --retry | --connect-timeout | --max-time) shift ;;
    https://*) url=$1 ;;
  esac
  shift
done
printf '%s\n' "$url" >>"$FIXTURE_LOG"
path=${url#https://}
path=${path%%\?*}
[ -f "$FIXTURES/$path" ] || exit 22
cp "$FIXTURES/$path" "$out"
"""

UNAME = r"""#!/bin/sh
case "$1" in
  -s) printf '%s\n' "$FAKE_OS" ;;
  -m) printf '%s\n' "$FAKE_ARCH" ;;
esac
"""


def program(version):
    return f"#!/bin/sh\necho 'belt {version}'\n".encode()


def archive(members):
    """A tar.gz of (name, bytes) regular files or (name, None, target) symlinks."""
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        for member in members:
            info = tarfile.TarInfo(member[0])
            if member[1] is None:
                info.type = tarfile.SYMTYPE
                info.linkname = member[2]
                tar.addfile(info)
            else:
                info.size = len(member[1])
                info.mode = 0o644
                tar.addfile(info, io.BytesIO(member[1]))
    return buffer.getvalue()


class Install(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.fixtures = self.tmp / "fixtures"
        self.bin = self.tmp / "bin"
        self.dest = self.tmp / "dest"
        self.bin.mkdir()
        for name, text in (("curl", CURL), ("uname", UNAME)):
            (self.bin / name).write_text(text)
            (self.bin / name).chmod(0o755)
        self.log = self.tmp / "urls.log"
        self.log.touch()

    def publish(self, tag, target, data, sums=None):
        name = f"belt-{tag}-{target}.tar.gz"
        directory = self.fixtures / DOWNLOAD / tag
        directory.mkdir(parents=True, exist_ok=True)
        (directory / name).write_bytes(data)
        if sums is None:
            sums = f"{hashlib.sha256(data).hexdigest()}  {name}\n"
        (directory / f"{name}.sha256").write_text(sums)
        return name

    def releases(self, releases, indent=2):
        """The release listing: (tag, flags, targets with archives) per release, newest first."""
        path = self.fixtures / API
        path.parent.mkdir(parents=True, exist_ok=True)
        listing = []
        for tag, flags, targets in releases:
            assets = []
            for target in targets:
                name = f"belt-{tag}-{target}.tar.gz"
                assets += [{"name": name, "uploader": {"login": "x"}}, {"name": f"{name}.sha256"}]
            # The API's field order: author, tag_name, draft, prerelease, assets, body.
            listing.append({"author": {"login": "x"}, "tag_name": tag, "draft": "draft" in flags,
                            "prerelease": "prerelease" in flags, "assets": assets, "body": "notes, {x}"})
        path.write_text(json.dumps(listing, indent=indent))

    def run_script(self, os_name="Linux", arch="x86_64", version="v9.8.7", script=SCRIPT):
        env = {
            "PATH": f"{self.bin}:/usr/bin:/bin",
            "HOME": str(self.tmp / "home"),
            "BELT_INSTALL_DIR": str(self.dest),
            "FIXTURES": str(self.fixtures),
            "FIXTURE_LOG": str(self.log),
            "FAKE_OS": os_name,
            "FAKE_ARCH": arch,
        }
        if version is not None:
            env["BELT_VERSION"] = version
        return subprocess.run([SHELL, str(script)], env=env, text=True, capture_output=True, timeout=60)

    def assert_installed(self, result, version):
        self.assertEqual(result.returncode, 0, result.stderr)
        belt = self.dest / "belt"
        self.assertEqual(belt.read_bytes(), program(version))
        self.assertEqual(belt.stat().st_mode & 0o777, 0o755)
        self.assert_clean()

    def assert_refused(self, result, message):
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(message, result.stderr)
        self.assert_clean()

    def assert_clean(self):
        if self.dest.exists():
            leftovers = [p.name for p in self.dest.iterdir() if p.name.startswith(".belt-install.")]
            self.assertEqual(leftovers, [])

    def urls(self):
        return self.log.read_text().split()

    def test_installs_the_named_version(self):
        self.publish("v9.8.7", "x86_64-unknown-linux-gnu", archive([("belt", program("9.8.7"))]))
        result = self.run_script()
        self.assert_installed(result, "9.8.7")
        self.assertIn("installed belt 9.8.7", result.stderr)
        self.assertIn("is not on PATH", result.stderr)

    def test_a_version_without_v_is_the_same_tag(self):
        self.publish("v9.8.7", "x86_64-unknown-linux-gnu", archive([("belt", program("9.8.7"))]))
        self.assert_installed(self.run_script(version="9.8.7"), "9.8.7")

    def test_replaces_an_existing_belt(self):
        self.dest.mkdir()
        (self.dest / "belt").write_text("old")
        self.publish("v9.8.7", "x86_64-unknown-linux-gnu", archive([("belt", program("9.8.7"))]))
        self.assert_installed(self.run_script(), "9.8.7")

    def test_each_machine_gets_its_target(self):
        cases = [("Darwin", "arm64", "aarch64-apple-darwin"), ("Linux", "aarch64", "aarch64-unknown-linux-gnu"),
                 ("Linux", "amd64", "x86_64-unknown-linux-gnu")]
        for os_name, arch, target in cases:
            with self.subTest(target=target):
                self.publish("v9.8.7", target, archive([("belt", program("9.8.7"))]))
                self.assert_installed(self.run_script(os_name=os_name, arch=arch), "9.8.7")
                self.assertIn(f"https://{DOWNLOAD}/v9.8.7/belt-v9.8.7-{target}.tar.gz", self.urls())

    def test_latest_is_the_highest_published_belt_tag_with_this_archive(self):
        linux = ["x86_64-unknown-linux-gnu"]
        # Numeric order (9.10 > 9.9); crate tags, pre-releases, drafts and a
        # release still being built (no archive for this target) are skipped.
        listing = [
            ("v9.13.0", (), ["aarch64-apple-darwin"]),
            ("v9.12.0", ("draft",), linux),
            ("v9.11.0", ("prerelease",), linux),
            ("v9.11.0-rc.1", (), linux),
            ("portool-v99.0.0", (), []),
            ("v9.10.0", (), linux),
            ("v9.9.0", (), linux),
            ("v9.2.0", (), linux),
        ]
        self.publish("v9.10.0", "x86_64-unknown-linux-gnu", archive([("belt", program("9.10.0"))]))
        # The API may answer indented or compact JSON.
        for indent in (2, None):
            with self.subTest(indent=indent):
                self.releases(listing, indent=indent)
                self.assert_installed(self.run_script(version=None), "9.10.0")

    def test_no_release_with_this_archive(self):
        self.releases([("v9.10.0", (), ["aarch64-apple-darwin"]), ("portool-v1.0.0", (), [])])
        self.assert_refused(self.run_script(version=None), "no belt release (vX.Y.Z) with x86_64-unknown-linux-gnu archives")

    def test_a_named_release_without_its_archive_says_so(self):
        self.assert_refused(self.run_script(version="v9.10.0"), "release v9.10.0 has no belt-v9.10.0-x86_64-unknown-linux-gnu.tar.gz")

    def test_a_tampered_archive_installs_nothing(self):
        self.dest.mkdir()
        (self.dest / "belt").write_text("old")
        good = archive([("belt", program("9.8.7"))])
        name = self.publish("v9.8.7", "x86_64-unknown-linux-gnu", archive([("belt", program("6.6.6"))]),
                            sums=f"{hashlib.sha256(good).hexdigest()}  belt-v9.8.7-x86_64-unknown-linux-gnu.tar.gz\n")
        self.assert_refused(self.run_script(), f"checksum mismatch for {name}")
        self.assertEqual((self.dest / "belt").read_text(), "old")

    def test_malformed_checksum_files_are_refused(self):
        data = archive([("belt", program("9.8.7"))])
        digest = hashlib.sha256(data).hexdigest()
        cases = [
            (f"{digest}  belt-v9.8.6-x86_64-unknown-linux-gnu.tar.gz\n", "is for belt-v9.8.6"),
            (f"{digest[:-1]}  belt-v9.8.7-x86_64-unknown-linux-gnu.tar.gz\n", "does not hold a SHA-256 digest"),
            (f"{digest[:-1]}z  belt-v9.8.7-x86_64-unknown-linux-gnu.tar.gz\n", "does not hold a SHA-256 digest"),
            (f"{digest}  a  b\n", "is not '<sha256>  <name>'"),
            (f"{digest}\n{digest}\n", "more than one line"),
        ]
        for sums, message in cases:
            with self.subTest(message=message):
                self.publish("v9.8.7", "x86_64-unknown-linux-gnu", data, sums=sums)
                self.assert_refused(self.run_script(), message)
                self.assertFalse((self.dest / "belt").exists())

    def test_a_bare_or_starred_checksum_is_taken(self):
        data = archive([("belt", program("9.8.7"))])
        digest = hashlib.sha256(data).hexdigest()
        for sums in (f"{digest.upper()}\n", f"{digest} *belt-v9.8.7-x86_64-unknown-linux-gnu.tar.gz\n"):
            with self.subTest(sums=sums):
                self.publish("v9.8.7", "x86_64-unknown-linux-gnu", data, sums=sums)
                self.assert_installed(self.run_script(), "9.8.7")

    def test_archives_with_more_than_belt_are_refused(self):
        cases = [
            [("belt", program("9.8.7")), ("../escape", b"x")],
            [("./belt", program("9.8.7"))],
            [("bin/belt", program("9.8.7"))],
            [("belt", None, "/bin/sh")],
        ]
        for members in cases:
            with self.subTest(members=[m[0] for m in members]):
                self.publish("v9.8.7", "x86_64-unknown-linux-gnu", archive(members))
                result = self.run_script()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("nothing was installed", result.stderr)
                self.assertFalse((self.dest / "belt").exists())
                self.assertFalse((self.tmp / "escape").exists())
                self.assert_clean()

    def test_a_belt_of_another_version_is_refused(self):
        self.publish("v9.8.7", "x86_64-unknown-linux-gnu", archive([("belt", program("9.8.6"))]))
        self.assert_refused(self.run_script(), "reports 'belt 9.8.6', not 'belt 9.8.7'")

    def test_unsupported_machines_are_refused(self):
        self.assert_refused(self.run_script(os_name="FreeBSD"), "unsupported OS: FreeBSD")
        self.assert_refused(self.run_script(arch="riscv64"), "unsupported architecture: riscv64")
        self.assertEqual(self.urls(), [])

    def test_a_malformed_version_is_refused(self):
        self.assert_refused(self.run_script(version="latest"), "BELT_VERSION must be vX.Y.Z")
        self.assert_refused(self.run_script(version="v1.2"), "BELT_VERSION must be vX.Y.Z")

    def test_a_directory_named_belt_is_left_alone(self):
        (self.dest / "belt").mkdir(parents=True)
        self.assert_refused(self.run_script(), "is a directory")

    def test_a_cut_off_download_runs_nothing(self):
        # `curl | sh` that stops mid-script: main is never called.
        text = SCRIPT.read_text()
        cut = self.tmp / "cut.sh"
        cut.write_text(text[: text.rindex("main \"$@\"")])
        result = self.run_script(script=cut)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.urls(), [])
        self.assertFalse(self.dest.exists())


class Static(unittest.TestCase):
    def test_parses_as_posix_sh(self):
        subprocess.run([SHELL, "-n", str(SCRIPT)], check=True)

    @unittest.skipUnless(shutil.which("shellcheck"), "shellcheck is not installed")
    def test_shellcheck(self):
        subprocess.run(["shellcheck", "-s", "sh", str(SCRIPT)], check=True)

    def test_every_installer_reads_the_same_archive_name(self):
        # The release workflow writes the names; the installers read them.
        expected = {
            ".github/workflows/belt-release.yml": 'archive="belt-${TAG}-${{ matrix.target }}.tar.gz"',
            "scripts/install.sh": 'archive="belt-$version-$triple.tar.gz"',
            "Cargo.toml": 'pkg-url = "{ repo }/releases/download/v{ version }/belt-v{ version }-{ target }.tar.gz"',
            "packaging/homebrew/belt.rb.tmpl": "releases/download/v@VERSION@/belt-v@VERSION@-aarch64-apple-darwin.tar.gz",
            "src/service/self_update/plan.rs": 'format!("belt-{}-{target}.tar.gz", self.tag())',
        }
        for path, line in expected.items():
            with self.subTest(path=path):
                self.assertIn(line, (ROOT / path).read_text())


if __name__ == "__main__":
    sys.exit(unittest.main())
