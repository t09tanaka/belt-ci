### Changed

- Within one placement tick a worker is no longer asked again for a forecast it already answered: the same workload (beside the same pending work, on the same worker boot) is answered from the first reply while it is young. A placement on the worker changes its pending work, so the next question to it is asked anew; decisions are those of asking every time.
