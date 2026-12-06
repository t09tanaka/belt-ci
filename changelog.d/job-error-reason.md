### Fixed

- A CI task whose job ended in an error of its own (a service that did not start, an environment that could not be built) now says why. `belt logs` shows `belt: the job failed before any step ran: <reason>` on stderr (or `belt: the job failed: <reason>` when steps ran and their logs do not hold it), and `belt show` gives the reason as the failure reason of the attempt. Before, the reason was only in the `belt-ci-task-result.json` output.
