### Changed

- The coordinator follows workers every 250 ms while an attempt is being placed, prepared or started and while a task waits in the queue, about once a second while commands run or an accepted attempt waits for a free slot, and at the heartbeat otherwise. A queue-only wait, or a placement the worker does not acknowledge, stops the early ticks after 40 in a row.
- The `running` and `terminal` receipts and the attempt's state edges are recorded with the worker's own times, kept between what the coordinator already knew and the time it received them, so a short job is no longer rounded to the follow interval.
- The idle-sleep inhibition is settled while the supervisor's setup runs instead of before it, and a worker's prepare wakes the moment a permit or a result is ready instead of at the next poll.
