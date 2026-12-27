# Changelog

All notable changes to fast-worktree are documented here. The format is
based on [Keep a Changelog](https://keepachangelog.com/), and this project
adheres to [Semantic Versioning](https://semver.org/) (pre-1.0: a breaking
change bumps the minor version).

## [Unreleased]

## [0.10.1] - 2026-12-27

### Fixed

- A killed deferred install was still taken for a running one when its PID had
  been reused by another process, so that `wait` never returned. A marker with
  a PID now counts as a running install only while the install lock is held.
- A second deferred install, started while one holds the lock, no longer runs
  beside it or overwrites its files.
- `.install.lock` is opened for reading as well as writing, so that inspecting
  the lock owner also works where a shared lock needs a readable descriptor
  (NFSv4 on Linux).

## [0.10.0] - 2026-12-11

### Added

- `FAST_WORKTREE_KEY_IDENTITY_<PRESET>` (and `Repository::with_preset_identity` for the library): the toolchain
  identity of one preset, which replaces `FAST_WORKTREE_KEY_IDENTITY` in the cache keys of that
  preset's projects, so that a change in a tool the preset does not use keeps its caches valid. Set but
  empty, the preset has no identity. Without it nothing changes.

### Changed

- Depends on toml 1 (from 0.8) and toml_edit 0.25 (from 0.22), the versions the rest of belt's workspace
  uses. Both need Rust 1.85, below fast-worktree's minimum of 1.89.

- `git worktree list` takes the registration lock shared instead of exclusive: lists run side by side,
  and still wait for a `worktree add`, `remove` or `prune` that is under way (and those for them), so
  a list never sees a half-made entry.
- Directories are cloned on Linux too, file by file with the `FICLONE` ioctl, where the file system
  reflinks (Btrfs, XFS with reflinks): the cache and clone stages that were macOS-only run there. Whether
  a directory can be cloned is asked of its file system (a probe file, once per device) and not taken
  from the platform, so on ext4 and tmpfs nothing changes. Only a refusal of `FICLONE` itself
  (`EOPNOTSUPP`, `EXDEV`, `EINVAL`, `ENOTTY`) is remembered as "no"; a probe that could not be written is
  asked again. A tree is cloned beside its destination and renamed into place, so a clone that fails
  leaves nothing at its destination, read-only directories included.

## [0.9.4] - 2026-12-09

### Fixed

- An install script (`prepare` running `husky`, say) that finds the
  repository's `.git/config` locked is now tried again for about 15 seconds,
  with a wait that doubles, instead of for under a second. Writers that
  fast-worktree does not serialize (`git branch -d`, a hook, the user's git)
  write that file too, and a lock that stayed taken longer than the old
  tries failed adds that ran many at once in one repository. When it still
  fails, the output says how old the lock file is, or that it is gone, so
  that a lock file left by a killed git can be told from a busy writer.

## [0.9.3] - 2026-12-08

### Added

- Caps on the cache's size besides the 7 days. In each project, for each
  runtime (the Node version, or the key commands' output), only the 2 most
  recently used entries are kept (`FAST_WORKTREE_CACHE_MAX_GENERATIONS`,
  `0` keeps all); the others go right after an entry of that project is
  stored, and by the hourly walk. Past 6 GiB for the whole cache
  (`FAST_WORKTREE_CACHE_MAX_GB`, fractions allowed, `0` is no cap), the
  hourly walk and `cache prune` remove the least recently used entries.
  Neither cap takes an entry used in the last 10 minutes, nor one of a
  project whose store lock a run holds (the size cap then stops, rather
  than take a more recently used entry). Before, every lockfile change left
  a whole `node_modules` in the cache for 7 days.
- `<entry>.size` next to a cache entry records the disk space it took when
  stored, so that the size cap does not walk every entry. An entry stored
  by an older version is measured once by a walk (at most 4 per walk).

## [0.9.2] - 2026-12-06

### Fixed

- Unit tests no longer write into the real user cache or set `FAST_WORKTREE_CACHE` from parallel test threads: each names its cache root per thread. The prerequisite skips in the CLI tests (git older than 2.48, no `script`, no npm) fail when `BELT_REQUIRE_FAST_WORKTREE=1`.

- Of several `add`s that find the same npm cache entry missing at once, one now makes it and the others wait for it, then clone it. Before, each ran its own `npm ci` for the same lockfile at the same time. The one that fills lets go as soon as the entry is saved (not after the project's own commands), a waiter prints `waiting for another add filling <entry>` first and counts the wait in the time shown, and when the entry was not made the waiters install at once instead of one after another. The `fill-*.lock` files a killed run leaves are removed by the cache sweep (`cache prune` and the sweeps `add` and `remove` start) once nothing holds them and they are ten minutes old.

## [0.9.1] - 2026-12-02

### Fixed

- Removing a worktree is faster on macOS when it holds no submodule. `remove` asked `git submodule status` whether the worktree has submodules, and Apple's Git runs that through a shell script that costs far more than the removal itself. It now looks at the index first and starts no submodule command when no entry is a submodule (mode `160000`). When one is, the check calls the Git helper behind the script directly, so a worktree with a submodule is still refused, and falls back to `git submodule status` for any other answer.

## [0.9.0] - 2026-11-26

### Added

- `CreateOptions::skip` / `with_skip` and `Skip` (`Skip::preset`,
  `Skip::dir`, `Skip::and`): projects that `Repository::create_worktree`
  leaves out of one worktree. Nothing of them runs (key commands, installs,
  verify, lifecycle scripts) and their cache entries are neither read nor
  written; such a worktree never takes a spare from the pool. An unknown
  preset name is an error. For a caller that prepares only the dependency
  kinds a task needs.
- `add --skip-preset <preset>` (repeatable), the same for the command.
  Without it `add` is as before.

## [0.8.0] - 2026-11-25

### Added

- `Repository::with_env`: variables (`PATH` among them) that every command
  of a library call runs with, over the process environment: the
  `key_commands`, the installs, the hooks and the helper processes; `npm`,
  `dart` and `flutter` and a hook's `requires` are looked up on that
  `PATH`. For a caller that activates a toolchain per call.
- `Repository::with_tool_identity`: an identity of the toolchain that is
  part of every cache key, next to the `key_commands` outputs, so that
  trees made with different toolchains never mix. The command reads the
  same from `FAST_WORKTREE_KEY_IDENTITY`, and the library hands it to its
  helper processes that way. Unset, the keys are as before.

## [0.7.0] - 2026-11-23

### Changed

- Nothing fast-worktree keeps is kept without bound, and no command has to
  be run to clean up: `add`, `remove`, `hook remove`, `install`, `pool fill`
  and the library calls that do the same delete what is old, from the
  places they write to (see "What is deleted by itself" in the README).
  - Kept refs under `refs/fast-worktree/kept/` are deleted by the next of
    those commands in the repository, at most once an hour, but never by
    `pool fill` (it mostly runs in the background, with its output in a
    log file). A worktree's `HEAD` whose commit a local branch or a tag has
    protects nothing and goes after 25 hours; a remote-tracking branch
    does not count as a holder, since somebody else can delete it. Any
    other ref goes after 30 days (what `kept prune` already dropped). Every
    such deletion is one line on stderr with the ref, the commit and why
    (held by which branch or tag, or the 30 days passed); the line printed
    when a ref is made now says the day. When the refs cannot be deleted
    (one changed meanwhile), none is, that is said once, and a later
    command tries again.
  - `kept prune` applies both rules (it used to go by age alone), and
    names the holder of each ref it deletes for that.
  - Cache entries unused for 7 days are deleted in every project of every
    repository, not only in the project that is installed again; a
    half-made entry (`<key>.tmp-<pid>-<n>`) of a run that is gone is
    deleted. Only names that fast-worktree makes are touched (a key with
    its `.ok` marker), so a cache directory shared with other things is
    safe.
  - A pool's `.new-*`, `.claimed-*` and `.no-hooks-*` leftovers of killed
    runs are deleted by the next command in the repository (no more waiting
    for `pool clear`), without taking the fill lock, once they were last
    touched 10 minutes ago (a pid says nothing about a fill in a container
    that shares the cache); `pool/misses` keeps the last 7 days; `fill.log`
    goes 7 days after the last fill wrote to it.
  - Spares beyond `[pool] size` are discarded by the next command in the
    repository when the size was lowered or the pool turned off.
  - A repository that ran no command for 7 days is not in use
    (`<cache>/<repo>/.main` records where its main checkout is and on which
    devices, and its modification time is the last command): its spares,
    what a fill left half made, `fill.log` and `misses` are discarded.
  - The whole cache directory of a repository goes when, on top of that,
    its main checkout was deleted: the directory the checkout was in is
    there, on the same device and inode as when a command last ran, the
    recorded host identity matches, and the path is missing (the parent is
    checked again afterwards). A disk that is not mounted at its mount
    point, a network or FUSE mount that is down, a cache shared with another
    machine and a record without devices, host identity or parent inode
    are not that, and keep it.
  - The registrations of spares whose directories are gone (a checkout
    that was moved leaves them: they are locked, so `git worktree prune`
    keeps them) are dropped by the next command in the repository: only
    those locked with the reason fast-worktree locks its spares with, at a
    spare's place in this cache.
  - `add`, `install` and `pool fill` also finish deleting the trash, as
    `remove` did.
  - The walk over the whole cache never waits for another repository's
    lock, runs no git, moves at most 200 things at a time with one
    background deleter for all of them, and touches no path outside the
    cache (a network mount that is down cannot hold a command up). What
    has to look at another repository's checkout is done by one detached,
    low-priority `fast-worktree cache retire` process (a hidden
    subcommand), which starts a deleter of its own for what it moves. A
    sweep no longer looks at a trash entry's sibling on another volume
    either: the deleter is given its note and then it.
- Lock files (`.store.lock`, `lifecycle.lock`, `fill.lock`, the
  registration lock in `.git`, the trash's `.lock`) and the directories
  that hold them are not deleted while their repository is there: versions
  0.4.0 to 0.6.0 lock the same paths without looking at the path again
  after locking, so unlinking one would let two processes hold the lock.
  They are a few empty files for a repository. (This version does look
  again when it takes one, except the trash's deleters, which queue with
  `lockf -k`.)
- `pool clear` removes the leftovers of killed runs that are 10 minutes
  old, not only those an hour old, but not those of a fill or an `add`
  that is alive.
- `pool/misses` is written under a lock on the file itself, so that `add`s
  at the same time each leave their line.

### Library

- `create_worktree` and `remove_worktree` make the sweeps themselves: no
  new call is needed. At most once an hour they delete the kept refs of
  their repository that are no longer needed (they deleted none before).
  Each deletion is a line in the call's log, and the new field
  `deleted_kept_refs` of `Created` and `Removed` lists them (`DeletedKeptRef`:
  ref, commit, and `KeptRefDeletion::HeldBy { holder }` or
  `KeptRefDeletion::Expired`), for a caller that discards the log.
- `fill_pool` makes the sweeps too, except that it deletes no kept refs.
- New `Repository::sweep_kept_refs()` applies the automatic rule at once
  and returns what it deleted.
- `Repository::prune_kept_refs(days)` is unchanged: age alone, as in 0.6.0.
- `sweep_trash` also walks the cache (at most once an hour). It starts no
  process: the repositories that are not in use are only looked at when a
  `Repository` call with a helper executable of this version, or the
  command, makes the walk.
- The helper executable (`with_helper`, `cli::run_with_helper`) is now also
  run as `fast-worktree cache retire <directories>`. One older than this
  version rejects that and nothing happens.
- A worktree entry that is already gone is no longer an error when a spare
  is unregistered.

## [0.6.0] - 2026-11-21

### Added

- `fast_worktree::cli::run_with_helper(args, helper)` runs the command line
  for a program that embeds the command, returns its exit code, and makes
  the background work it starts (`pool fill`, `install --changed
  --deferred`) re-exec `helper` instead of the running binary. An embedding
  binary started through a link named `fast-worktree` passes the link: on
  Linux the running binary resolves to the embedding program itself, which
  does not understand `pool fill`, and the pool was never refilled. The
  `cli` module is now documented.

### Changed

- `cli::run` returns the exit code of a usage error, `--help` and
  `--version` instead of exiting in clap; the `fast-worktree` command
  prints and exits as before.

## [0.5.0] - 2026-11-20

### Added

- A library. `fast_worktree::Repository` creates worktrees (`create_worktree`:
  a new branch, an existing branch or a detached `HEAD`, with the pool, the
  cache and the hooks as `add` does them), removes them (`remove_worktree`
  with `RemoveMode::Strict` as `remove`, or `RemoveMode::Discard` as `hook
  remove`, trash and kept refs included), reads the effective settings
  (`config`: `.fast-worktree.toml`, the pool size, `.worktreeinclude`),
  fills the pool (`fill_pool`) and lists and prunes kept refs. Errors are a
  typed `Error` enum; output goes to the terminal, nowhere or the result's
  `log` (`Output`).
- A program that embeds the library and the `fast-worktree` command share
  locks, pool, cache, trash and kept refs safely, in the same places and
  formats; a test drives both concurrently on one repository.
- The `cli` feature (on by default) builds the command line. A program that
  only uses the library can leave clap out with `default-features = false`.

### Changed

- Library removal refuses worktrees containing the process cwd instead of changing cwd.

- The command is a thin adapter over the library crate. Its behavior,
  output, exit codes, defaults, file locations and state formats are
  unchanged.

## [0.4.0] - 2026-11-14

### Fixed

- Coordinate worktree registration, inspection, branch switching and removal
  across fast-worktree processes sharing a repository. Concurrent operations
  no longer read another registration's incomplete Git administrative files.
  Pool worktrees use the same coordination.

### Changed

- Native Git hooks retain their behavior and run within the repository
  operation's lock. A long native hook serializes other fast-worktree Git
  metadata operations on that repository; dependency installation and configured
  fast-worktree preparation hooks remain outside this lock.
- Synchronous Git metadata re-entry from a native hook into the same repository
  now fails immediately instead of deadlocking. The inherited marker never
  bypasses the lock. Raw Git commands do not participate in this coordination.

## [0.3.2] - 2026-11-04

### Changed

- What is moved to the trash is deleted at the lowest CPU priority
  (`nice -n 19`) and, on macOS, one deletion at a time across processes
  (`lockf` on `.lock` in the trash). Several worktrees removed together had
  their `rm -rf` running side by side, each taking a core, and as many again
  in fseventsd and the kernel, from the builds and tests still running.

## [0.3.1] - 2026-10-27

### Added

- `config check --staged` checks what the next commit has, for a
  pre-commit hook: `.fast-worktree.toml` is read from the index, and a file
  exists when it is in the index. A partly staged commit (a new lockfile
  without its `[[clone]]`, or a `[[clone]]` whose lockfile is not staged)
  no longer passes because the files on disk are complete.

### Changed

- `config check` says why it has nothing to report: without any
  `[[clone]]` (the projects are detected, so no lockfile is unlisted), or
  without a `.fast-worktree.toml`. It used to exit 0 without a word.
- `plan --help` says that `plan` runs the `key_commands` and `verify`, as
  the README does, instead of "changing nothing".
- The README says that the `dart` preset never clones `.dart_tool`, and why.
- The pre-commit example uses `--staged`, and shows how to take the exit
  code under `sh -e` (husky): with `|| rc=$?`, not `; rc=$?`.

## [0.3.0] - 2026-10-27

### Added

- `[[clone]]` in `.fast-worktree.toml`: one kind of entry for what each
  worktree gets. `preset = "npm"` and `preset = "dart"` with a `dir` fill
  in what a detected project gets (`path`, `key`, `key_commands`, the
  install and its checks); any of `key`, `key_commands`, `install`,
  `verify`, `rewrite_paths` and `after` replaces a preset's default. A
  `[[clone]]` without a preset names a directory (`path`) and the files
  whose contents decide whether a copy can be reused (`key`), and is made
  present from the cache, else from a registered worktree whose `path`
  records the same key (or, without that record, whose key files are
  byte-identical, whose `key_commands` print the same and where `verify`
  passes), else by its `install`, whose result is cached. After a clone,
  `verify` must pass, `rewrite_paths` replaces the source worktree's path
  with the new one in its text files, and `after` runs. The key is
  recorded in `<path>/.fast-worktree-key` only once all of that succeeded,
  and only a `path` with that record (or where `verify` passes) counts as
  installed, for `check`, `install` and as a source; when the install,
  `verify` or an `after` fails, `path` is moved away. A `path` that is
  there without that record and that `verify` does not vouch for (a
  build's output, a hand-made `Pods`) is not fast-worktree's: `install`
  leaves it as it is and says so, `check` lists it apart without asking
  for an install, and only `install --changed` makes it again. A `path`
  that is made again (that one, or one recorded from other key files) is
  moved away only once its replacement is complete, and put back when
  nothing can replace it (no cache entry, no worktree, no `install`) or
  the replacement fails; the Bundler preset's directory in the worktree
  is handled the same way. Targets with a preset are installed before
  those without.
- fast-worktree touches only what is its own: a `[[clone]]` (or a project
  found by its lockfile) whose `dir`, `path` or `key` leads out of the
  worktree through a symlink, whose `path` holds tracked files, or whose
  `path` holds another target's `path` or `dir`, is refused with the
  reason, and `path` is looked at again right before it is moved away,
  cloned into, rewritten or handed to the cache. A `[[clone]]` that is
  refused stops the command; a project found by its lockfile (without any
  `[[clone]]`) is left out with a warning on stderr, and `add`, `hook
  create`, `check` and `install` go on with the others.
- When a `.fast-worktree.toml` has at least one `[[clone]]`, only what the
  entries list is handled; without any, the tracked lockfiles are detected
  as before, with the same cache keys.
- `remove`, and `hook remove` for a worktree it does not keep, move the
  directory of each `[[clone]]` without a preset into the cache once the
  worktree has been moved into the trash (a rename), when it matches its
  key or passes `verify` and the cache has no entry for that key, so the
  next worktree clones it. A removal that stops before that leaves the
  worktree whole.
- `config init [--dry-run]` adds a `[[clone]]` for each tracked lockfile
  that has none, keeping the rest of the file and its comments.
- `config init` stops, writing nothing, when a `[[clone]]` does not
  resolve, rather than add a second entry for its project.
- `config check` exits 1 when a tracked lockfile is in no `[[clone]]`, a
  `[[clone]]` names a file that does not exist or is not tracked, or the
  file has a mistake: it does not parse, an unknown key or section (such
  as `[[clones]]`), an `[[ignore]]` without a `reason`, an unknown preset,
  a `path` that does not fit its preset, or a target fast-worktree refuses
  to touch (above). It runs a few `git ls-files`, for pre-commit hooks and
  CI. Without `[[clone]]` it does not compare the lockfiles but reports
  the rest.
- `plan [<path>]` lists, for each target, where its files would come
  from (a cache entry, a worktree, an incremental install, an install)
  and why the sources before it are not used. It installs nothing, but
  runs the `key_commands` and `verify` (never in a cache entry: a clone is
  checked once it is made, and `plan` says so), which, like `install` and
  `after`, are the repository's own commands, run by the post-checkout
  hook too and trusted as `post_add` hooks are.
- A Bundler preset, `preset = "bundler"`, and a tracked `Gemfile.lock` is
  a project for auto-detection, `config init` and `config check`. The
  directory Bundler installs into (`BUNDLE_PATH` from the project's
  `.bundle/config`, the environment or `~/.bundle/config`, else
  `<dir>/vendor/bundle`) is cloned from the cache or a worktree with the
  same `Gemfile.lock`, `ruby -v` and `RUBY_PLATFORM`, then checked with
  `bundle check --dry-run` (a clone it turns down is thrown away); else
  `BUNDLE_PATH=<path> bundle install` runs and its result is cached. A
  `BUNDLE_PATH` outside the worktree (or through a symlink out of it), or
  one that holds tracked files, is never cloned or moved away: `bundle
  check --dry-run`, else `bundle install`. Every check has `--dry-run`, so
  none writes `Gemfile.lock`.
- `[[ignore]]` in `.fast-worktree.toml` (`dir`, an optional `preset`, and
  a required `reason`) leaves a project out on purpose: auto-detection
  skips it, `config init` does not add it, and `config check` does not
  report its lockfile as unlisted. `config check` reports an `[[ignore]]`
  whose directory has no tracked lockfile as missing, and one that a
  `[[clone]]` also lists as invalid.

### Changed

- `remove` no longer stops at a `.fast-worktree.toml` it cannot read: it
  says so, runs no `pre_remove` hook, keeps nothing in the cache, and
  removes the worktree after its usual checks, as `hook remove` does
  (which no longer runs hooks from an empty config in its place). The
  warning says first that no `pre_remove` hook was run, and names the
  file it could not read.

### Fixed

- Two runs storing the same cache entry at once could leave it with the
  records (`<entry>.src`, `<entry>.ok`) of the one whose copy was not
  kept. The check that the entry is not there, the records and the rename
  into place are now done under a lock in the project's directory of the
  cache.
- The post-checkout hook (`check --post-checkout`) cloned the detected
  projects in a new worktree whose `.fast-worktree.toml` it could not read;
  it now says so and does nothing, as plain `check` does.
- `wait` could report "the background install stopped before it
  finished" for an install that was running: the marker was rewritten in
  place when the background process put its pid in it, and a marker read
  empty in that moment looked interrupted. The marker and the result file
  are now written to a temporary file and renamed over the old one.

## [0.2.1] - 2026-10-27

### Changed

- `npm ci` no longer holds the repository's lifecycle lock, so the
  projects of a first install download at once instead of one after
  another. It runs with `--ignore-scripts`; then, holding the lock, `npm
  rebuild <names>` runs the install scripts of the dependencies that have
  one and `npm run <script>` the project's own `preinstall`, `install`,
  `postinstall` and `prepare`, in npm's order. The tree is the one `npm
  ci` makes, `node_modules/.package-lock.json` and build output included.
  The incremental install does the same with `npm install
  --ignore-scripts`, rebuilding only the dependencies that are new or
  changed. Until the scripts are done, the tree carries
  `node_modules/.fast-worktree-scripts-pending` and does not count as
  installed. A lockfile with a git dependency or a link (workspaces), and
  a project whose `npm rebuild` fails, are installed with their scripts
  under the lock as before; with npm's `ignore-scripts` set, no script
  runs.
- The time a step waited for the lifecycle lock is printed apart from the
  time it took: `clone  . from … (0.3s, waited 4.1s for lifecycle lock)`.
  Before, a clone of a few kilobytes could show the minute it waited for
  other projects' `npm ci`.
- `add` runs `git worktree add` with `--quiet`: git's `Updating files: N%`
  progress and its "Preparing worktree" lines no longer fill the output.
  Its errors are still printed.
- `remove --delete-branch` counts a branch as merged when its commit is
  reachable from its upstream, `origin/<default>` or the local
  `<default>` branch, and deletes it with `git branch -D` if it has not
  moved since. Before, a branch without an upstream was compared with the
  main checkout's `HEAD`, so a merged branch was kept when the main
  checkout was behind or on another branch. An unmerged branch still stops
  `remove` before anything is removed.
- `cache prune` prints each entry as `cache ls` names it (`.` for the root
  project, not `_root`).

### Added

- `install root` installs the project at the repository root, and a
  project can be named by the last part of its directory (`lambda` for
  `provision/lambda`) when no other project's ends the same way; otherwise
  the error lists them. An unknown project's error lists the projects.
- `cache ls` lists the directories of the layout before 0.2.0 (a
  repository's name without the hash) apart, under `LEGACY`, instead of
  as entries with shifted columns, and `cache prune --legacy` moves them to
  the trash.

### Fixed

- The project's own `install` script, after a clone, no longer runs its
  `preinstall` and `postinstall` a second time (`npm run` is called with
  `--ignore-scripts`, which runs the named script alone).

## [0.2.0] - 2026-10-27

The first published release. It includes everything listed under
[0.1.0](#010---2026-10-27), which was not published on its own; the
changes and fixes below are relative to it.

### Added

- Incremental npm installs: when no cache entry or worktree matches a
  changed lockfile, the project's most recently used cache entry for the
  same Node version is cloned and updated with `npm install
  --prefer-offline --no-audit --no-fund`. The result is used only if
  `package-lock.json` is unchanged afterwards and the installed tree
  matches it; otherwise the lockfile is restored and `npm ci` runs.
  Printed as `delta  <dir> from <entry>`.
- `[[skip_lifecycle]]` in `.fast-worktree.toml` (`dir`, `script`,
  `if_equal`): after a clone, a project's own lifecycle script is not run
  when every listed pair of files is byte-identical. A missing file is
  never equal.
- `.worktreeinclude` (`.gitignore` syntax, read from the main checkout):
  `add` copies the gitignored files it matches into the new worktree,
  without overwriting anything there.
- Dart and Flutter projects, one per tracked `pubspec.lock`: `flutter pub
  get --offline`, then online if that fails, or `dart pub get` without
  Flutter; a note when neither is installed.
- `check --post-checkout <prev> <new> <flag>` for a `post-checkout` hook:
  on a new worktree or clone it clones what the cache or other worktrees
  have and lists the rest; on other checkouts it only lists. Always exits
  0; does nothing with `CI` set or `FAST_WORKTREE_SKIP=1`. `add` sets
  `FAST_WORKTREE_SKIP=1` for its `git worktree add`.
- `install --changed`: also install again where the lockfile or the Node
  version changed since the last install (recorded in
  `node_modules/.fast-worktree-key` and `.dart_tool/fast-worktree-key`).
- `cache ls` and `cache prune [--older-than <days>]`.
- A pool of ready worktrees, off unless `[pool] size` is set in the main
  checkout's `.fast-worktree.toml` or in
  `$XDG_CONFIG_HOME/fast-worktree/config.toml` (default
  `~/.config/fast-worktree/config.toml`). Spares are made under
  `<cache>/<repo>/pool` with `git worktree add --detach` of origin's default
  branch, `install` and `git worktree lock`. `add` takes one by renaming
  it, moves it into place with `git worktree move`, switches to the new
  branch, installs only the projects whose lockfile changed, runs the
  other projects' own install steps again where the worktree now is, and
  when it is done starts `pool fill` in the background, in a session of
  its own (after a background install of `hook create`, when there is
  one). Without a spare, or when the move fails, `add` creates the
  worktree as before, counts a miss, and starts the refill the same way.
  The repository's own git hooks do not run when a spare is made; they run
  on the `git switch` in the worktree where it ends up.
- `pool status`, `pool fill`, `pool refresh` and `pool clear`.
- `hook create` and `hook remove` for Claude Code's `WorktreeCreate` and
  `WorktreeRemove` hooks, and `hook print-config` to print them for a
  settings file. `hook create` makes `<main>/.claude/worktrees/<name>` on
  branch `worktree-<name>` from origin's default branch, prints only the
  path on stdout, installs what can be cloned and leaves the rest to a
  background `install --changed`, in a session of its own; it fails only
  when git does. It always starts from origin's default branch (Claude
  Code's `worktree.baseRef` is not read). `hook remove` deletes the
  worktree even with changes and deletes `worktree-<name>` only when its
  commit is on another ref. It keeps the worktree in the trash for at least
  24 hours, with the command to restore it, when it has uncommitted or
  untracked changes (whatever `status.showUntrackedFiles` says), when it
  has submodules checked out (their git directories are moved into them
  first, so unpushed submodule commits go with it) or when another
  registered worktree is inside it (that one stays registered where it is now). Any
  checked-out submodule counts, whatever the layout of its git directory.
  If a submodule's git directory cannot be moved, the ones already moved
  are put back. Commits that would be lost are kept in a group of refs per
  removal, `refs/fast-worktree/kept/<name>-<date>-<time>/`: `head` for a
  kept worktree's `HEAD` that is not on a branch that stays (and for a
  detached `HEAD` on no other ref), `sub/<path>` for each checked-out
  submodule's `HEAD` of a kept worktree, fetched into the main repository.
  A detached worktree inside gets its own group. It stops a background
  install still running in the worktree first. It removes only the
  worktree's own entry from git, also when the path is already gone, and
  never runs `git worktree prune`. It refuses, before the `pre_remove`
  hooks, a worktree the user locked, one that cannot be renamed away, and
  one with a submodule git directory that cannot go with it.
- Fetches of `hook create` and `pool fill` never wait for a prompt:
  `GIT_TERMINAL_PROMPT=0`, and `-o BatchMode=yes` added to the user's
  `GIT_SSH_COMMAND` or `core.sshCommand` (or `ssh`). `hook create` gives
  its fetch at most 5 seconds and `pool fill` 60; after that, or when the
  fetch fails, they go on from origin's default branch as last fetched.
- A spare from the pool keeps no `node_modules` with an absolute symlink,
  and after it is moved into place its npm projects' own install scripts
  run again there, and in the ignored files Flutter generates in its Dart
  projects (`.dart_tool/`, `ios/Flutter/`, `*/flutter/ephemeral/`,
  `macos/Flutter/ephemeral/`, `.flutter-plugins*`) the path where it was
  made is replaced with the new one (text files only).
- The projects' own lifecycle runs (`npm ci`, `npm install`, and the
  scripts run again after a clone or a move) take a lock per repository,
  `<cache>/<repo>/lifecycle.lock`, so that only one runs at a time, and
  one that fails because git could not lock a config file is run again
  (at most twice).
  `pool clear` and a spare that cannot be used remove only their own
  entries from git.
- `wait [<path>]`: wait for the background install of `hook create`;
  `check` says when one is running.
- `kept ls` and `kept prune [--older-than <days>]` (default 30, going by
  the date in the ref's name) for `refs/fast-worktree/kept/`. `git push
  --mirror` pushes those refs; the README says so.
- `install` leaves alone a `node_modules` that yarn (`.yarn-integrity`,
  `.yarn-state.yml`), pnpm (`.modules.yaml`) or bun (`.bun`, or no
  `.package-lock.json` next to `bun.lock` / `bun.lockb`) made, with a note,
  instead of moving it away and running `npm ci`.

### Changed

- The fetch of `add` (without a start point) runs like those of `hook
  create` and `pool fill`: it never waits for a prompt, and it is stopped
  after `--fetch-timeout <secs>` (default 30). When it fails or is
  stopped, the branch starts from origin's default branch as last fetched,
  with a note on stderr; only when there is no such ref does `add` fail.
  Before, a credential helper that waited without a terminal held `add` up
  for good.
- Cache entries are checked for absolute symlinks once, when stored, and
  marked with `<entry>.ok`; clones from the cache no longer walk the tree.
  An install result with an absolute symlink is not cached.
- `check` names the ecosystem: `missing deps: api (npm)`.
- `remove` points to `pool clear` when asked to remove a spare.
- `remove` stops a background install of `hook create` still running in
  the worktree before moving it, as `hook remove` does.
- The tree check compares a registry tarball's `resolved` without its
  scheme and host, so a tree installed through a registry mirror matches;
  git (`git+...`, `#<commit>`), `file:` and link sources are compared
  whole.
- `cache ls` and `cache prune` leave the pool's spares alone.

### Fixed

- A project's own lifecycle script failing after a clone, or `npm ci`
  failing, no longer leaves a `node_modules` that the next `install`
  skips as present.
- `remove --delete-branch` refuses a branch that `git branch -d` would
  keep before removing anything, instead of removing the worktree and
  then failing.
- `.worktreeinclude` never copies another repository: registered
  worktrees and directories with their own `.git` are left out, and a
  matching directory with one inside (`.claude/` with
  `.claude/worktrees/<name>/`) is copied around it.
- No command panics (exit code 101) any more when its stdout or stderr is
  a pipe whose reader has gone, as in `fast-worktree pool status | head
  -1`: what cannot be written is dropped and the command carries on.
  `check` exits 0 then, as always.
- `wait` no longer reports a background install that finished between
  its look at the marker and its check of the process as interrupted.
- `install --changed` installs again when a git dependency moved to
  another commit (the tree check now compares `resolved`).
- `remove` finds the entry of a worktree whose `gitdir` file is relative
  (`worktree.useRelativePaths`).
- A tree installed from a `lockfileVersion` 1 lockfile, which has no
  `packages` to compare, is cached when npm recorded it in
  `node_modules/.package-lock.json`.

## [0.1.0] - 2026-10-27

Not published on its own: it is part of 0.2.0, the first published
release.

### Added

- `add <path> -b <branch> [<start-point>]`: `git worktree add`, then
  `install`, then the `post_add` hooks. Without a start point, the branch
  starts from origin's default branch, fetched first.
- `install [--root <dir>] [<project-dir>...]`: for every tracked
  `package-lock.json`, make `node_modules` present by cloning a cache entry
  (keyed by the lockfile's hash and `node -v`), else cloning a matching
  worktree, else `npm ci`. Projects run in parallel. On macOS, clones are
  one `clonefile(2)` call per directory; elsewhere only `npm ci` is used.
  A tree matches a lockfile when `node_modules/.package-lock.json` agrees
  on every entry's version, integrity, resolved source and link; only such
  a tree is cached or cloned from. A `node_modules` without
  `.package-lock.json` is installed again.
- `check [--quiet]`: list projects without
  `node_modules/.package-lock.json`. Always exits 0.
- `remove <path> [--delete-branch]`: refuse the main checkout, non-roots,
  locked worktrees, worktrees with another worktree inside, dirty ones
  (untracked files count whatever `status.showUntrackedFiles` says, and a
  failing `git status` counts as dirty), submodule worktrees, and ones that
  cannot be renamed; otherwise run the `pre_remove` hooks, rename the
  worktree into the trash, delete its own entry under `.git/worktrees/`
  (never `git worktree prune`, which would also drop worktrees on an
  unmounted volume) and delete the files in the background.
- `.fast-worktree.toml` with `post_add` and `pre_remove` hooks (`run`,
  optional `requires`), given `FAST_WORKTREE_PATH` and
  `FAST_WORKTREE_MAIN`.
