### Added

- `source::SourceSnapshot` has a new `changed_files`: the files the captured content changes since its merge base with the recorded `origin_base`, for `PinnedPlanOptions::changed_files`. `None` when unknown (no `origin_base`, no common history, a directory capture). It is not part of the manifest, so source ids are unchanged.
