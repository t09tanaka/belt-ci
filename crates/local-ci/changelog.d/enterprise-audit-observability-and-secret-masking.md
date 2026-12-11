### Added

- New public module `output_mask`: a masker for output arriving in pieces that replaces fixed values and the
  values a step registers with the GitHub Actions command `::add-mask::<value>` (the command line itself is
  rewritten to `::add-mask::***`).

### Security

- Step output is masked on its way to the log: the GitHub token and values registered with `::add-mask::` never
  reach the log file, even while the step runs (before, the token was only replaced once the step was over).
  Registered values are also masked in the job's later steps and in its recorded errors.
