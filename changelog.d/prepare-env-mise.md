### Fixed

- A task that needs a Python (or other mise-installed) toolchain no longer breaks the user's own mise shims. The install-time `MISE_*` variables (private data directory, no config, no auto-install) were carried into the activation, so `fast-worktree add` and every step ran `node` through a mise that looked in the empty private directory and failed with "node is not a valid shim".
- The same holds for a nodenv or fvm install: its `NODENV_*` / `FVM_*` install-time variables no longer reach the activation either.
