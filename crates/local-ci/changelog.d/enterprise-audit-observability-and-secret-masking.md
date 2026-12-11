### Added

- New public module `output_mask`: a masker for output arriving in pieces that replaces fixed values and the
  values a step registers with the GitHub Actions command `::add-mask::<value>` (the command line itself is
  rewritten to `::add-mask::***`).
- `StepExecutor::registered_masks` (default: none): the values an executor's own output masking registered from
  `::add-mask::`, asked after each step it ran; the job masks them in its later texts and does not pass on a job
  output that holds one.

### Security

- Step output is masked on its way to the log: the GitHub token and values registered with `::add-mask::` never
  reach the log file, even while the step runs (before, the token was only replaced once the step was over).
  Registered values are also masked in the job's later steps and in its recorded errors.
- A job output that holds a value registered with `::add-mask::` is not passed on, as one holding the GitHub
  token is not.
- The output of a process a step leaves running for later steps is still read and masked into the step's log
  after the step ends, so the process does not get a broken pipe.
