### Fixed

- A CI task's CPU share (threads and task-traffic-controller step weight) is now the CPU divided by the larger of the attempts running commands and the attempts the worker holds (up to `max_active_task`). With staggered arrivals the old count gave the first steps large weights that together exceeded the budget, so only 2 or 3 of 6 placed tasks were admitted at once; now all of them are. A lone task is still not limited.
