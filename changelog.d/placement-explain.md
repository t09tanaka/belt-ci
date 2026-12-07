### Changed

- A connected worker that does not hold the source of a run yet is now left out of a placement as `source_pending` ("source not delivered yet"), not as `unreached`, so `belt ci`, `belt top` and the recorded decision no longer read as if it were down. `unreached` stays for a worker that did not answer.
- The `attempt_placed` event now carries a `decision` summary: why the winner won, whether it held the source, each compared worker with its priority and compared value, and each worker left out with its reason (at most 16 of each).
- A task pinned to the submitting member's local worker (`in_place`, `exec --local`) does not name the other workers as `source_pending`, and the estimate of a queued task now lists the workers a placement would leave out as `source_pending`, so the two agree.
- `decision.more` of the `attempt_placed` event is now `more_compared` and `more_excluded`.
- An exclusion reason this version does not know (written by a newer one) now reads as `unknown` instead of failing the parse of a task list.
