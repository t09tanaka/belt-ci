#!/usr/bin/env python3
import importlib.util
from pathlib import Path
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("cf", Path(__file__).with_name("changelog-fragments.py"))
cf = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cf)

BASE = "# Changelog\n\n## [Unreleased]\n\n### Fixed\n\n- old\n\n## [1.0.0] - 2026-01-01\n\n- first\n"


class Fold(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        (self.dir / "CHANGELOG.md").write_text(BASE)
        (self.dir / "changelog.d").mkdir()

    def tearDown(self):
        self.tmp.cleanup()

    def frag(self, name, text):
        (self.dir / "changelog.d" / name).write_text(text)

    def test_fold_orders_sections_and_deletes(self):
        self.frag("b.md", "### Fixed\n\n- b fix\n")
        self.frag("a.md", "### Added\n\n- a add\n\n### Fixed\n\n- a fix\n")
        self.frag("README.md", "ignored")
        self.assertTrue(cf.fold(self.dir / "CHANGELOG.md"))
        out = (self.dir / "CHANGELOG.md").read_text()
        self.assertEqual(
            out,
            "# Changelog\n\n## [Unreleased]\n\n### Added\n\n- a add\n\n### Fixed\n\n- old\n\n- a fix\n\n- b fix\n\n"
            "## [1.0.0] - 2026-01-01\n\n- first\n",
        )
        self.assertEqual([p.name for p in (self.dir / "changelog.d").iterdir()], ["README.md"])

    def test_release_heading(self):
        self.frag("a.md", "### Changed\n\n- c\n")
        cf.fold(self.dir / "CHANGELOG.md", "1.1.0", "2026-02-02")
        out = (self.dir / "CHANGELOG.md").read_text()
        self.assertIn("## [Unreleased]\n\n## [1.1.0] - 2026-02-02\n\n### Changed\n\n- c\n\n### Fixed\n\n- old\n", out)

    def test_no_fragments_is_noop(self):
        self.assertFalse(cf.fold(self.dir / "CHANGELOG.md"))
        self.assertEqual((self.dir / "CHANGELOG.md").read_text(), BASE)

    def test_check_rejects_bad_fragments(self):
        cl = self.dir / "CHANGELOG.md"
        self.frag("empty.md", "  \n")
        self.frag("unknown.md", "### Misc\n\n- x\n")
        self.frag("nosection.md", "- x\n")
        self.frag("noentry.md", "### Fixed\n\n")
        self.frag("ok.md", "### Fixed\n\n- x\n")
        errors = "\n".join(cf.check([cl]))
        for name in ["empty.md", "unknown.md", "nosection.md", "noentry.md"]:
            self.assertIn(name, errors)
        self.assertNotIn("ok.md", errors)

    def test_repo_fragments_are_valid(self):
        self.assertEqual(cf.check([cf.ROOT / c for c in cf.CHANGELOGS]), [])


if __name__ == "__main__":
    unittest.main()
