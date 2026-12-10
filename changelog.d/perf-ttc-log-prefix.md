### Changed

- `belt traffic` and `belt exec --in-place --local` start the embedded task-traffic-controller's own
  stderr lines with `belt:` (`belt: waiting ...`, `belt: cleanup: ...`) instead of
  `task-traffic-controller:`. Run through a link named `task-traffic-controller`, the
  tool keeps its own name.
- The supervisor's admission rounds no longer work out a wait estimate and the holders on every attempt
  (`managed::try_admit_lean`); it never used them.
