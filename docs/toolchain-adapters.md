# Private toolchain adapter API (S20b)

`toolchain::adapters` supplies closed installation plans, durable installation
receipts, and per-attempt activation contracts. Public command submission freezes
source declarations before persistence and routes configured recipes through the
shared setup builder. Operator profiles remain base worker identities; each task
receives an activated environment. Native observations remain distinct from
eligibility to install a selected version.

The trusted parent supplies an authenticated catalog digest and explicit alias
or expression resolutions to `resolve`. This API checks those resolutions
against the existing captured `FrozenToolchains` constraints and binds the
selection authority to the unselected contract. (The worker's own range
resolution through the user's mise, spec 22.1, lists versions with
`mise ls-remote` and records the choice as `worker_installer_v1` evidence;
that listing lives in the worker agent, not in this API.) It does not fetch catalogs,
read the live checkout, trust an installed manager's default, or authenticate a
caller-supplied digest. Catalog authentication is a required integration duty.
`plan` requires that exact evidence and concrete selection; retry never floats.

The trusted operator supplies absolute, captured regular manager/runtime
identities and a fixed search path. Symlinked operator executables must first
be resolved by the operator configuration reader. Projects cannot select these
paths. The recipes are fixed argv, with a cleared environment required by the
executor, a private working directory/HOME/config/cache/tmp, and these mappings:

| Adapter | Supported selection | Explicit preparation |
| --- | --- | --- |
| nodenv | node | Trusted node-build dependency: exact version and private `NODENV_ROOT/versions/<version>` prefix; no plugin/default discovery |
| rustup | rust | `toolchain install <exact>-<explicit-host> --profile minimal --no-self-update`, private RUSTUP_HOME/CARGO_HOME |
| mise | node, python, go, ruby | `install-into <tool>@<exact> <private-payload>`, no config/env/hooks and private mise directories |
| fvm | flutter | `install <exact> --skip-pub-get`, private FVM_CACHE_PATH, explicit SDK setup before finalization |
| corepack | npm, pnpm, yarn | `install --global <manager>@<exact>[+sha…]` within unique private COREPACK_HOME, then `enable --install-directory <private-bin> <manager>` |

Go probes use `go version`. Go probe and consumer environments force
`GOTOOLCHAIN=local`, overriding base environment values so module/workspace
requirements and persisted Go settings cannot switch or download another
compiler. A project requiring a newer compiler fails with the selected local
compiler rather than changing the frozen receipt. See [Go toolchain
selection](https://go.dev/doc/toolchain#select) and [Go version
command](https://pkg.go.dev/cmd/go#hdr-Print_Go_version).

Corepack's private LastKnownGood is allowed; host defaults are untouched.
Corepack activation disables project-spec/default-to-latest/network/auto-pin and
`.corepack.env` loading. Distribution integrity is passed as the frozen Corepack
descriptor. Other adapters reject distribution-hash contracts they cannot
honestly enforce. Unsupported tool mappings (including standalone Dart and
non-semver channel identities without concrete resolution) fail explicitly.
Xcode/license acceptance, Docker Desktop and system package installation stay
manual, with action reasons; this API never accepts legal terms or runs sudo.

`AdmittedExecutor` is a trusted host interface, not a token or proof that TTC
admission occurred. There is deliberately no production process executor here.
Its implementation must clear inherited environment, use the exact supplied
argv/env/cwd, retain at most bounded stdout, enforce deadlines and cancellation,
and own process groups through complete drain. `install_admitted` must only be
called by the existing admitted setup builder. The nonblocking per-install file
lock prevents simultaneous publication; it is not a second scheduler or a
replacement for setup singleflight, builder reference counting or TTC permits.

Preparation publishes only after fixed concrete-version probes succeed. Flutter
initialization probes occur only here, never during detection/activation.
Receipt publication uses an owned nofollow 0600 file, fsync, rename and directory
fsync. Receipts bind the recipe/version, external manager/runtime bytes, probe
output digests and a bounded installed-file manifest. The manifest rejects
special files, hard links, writable/shared ownership and escaping links.
Before the receipt is written (after the probes), the installed tree the
manifest names (the payload, and Corepack's activation `bin/`) is sealed: every
write bit of its regular files and directories is cleared, walking by
descriptor without following links; the root keeps its 0700. A task can then
not write into an install (a Python run by npm's node-gyp skips its
`__pycache__` instead of changing the tree). Each entry is opened with
`O_NOFOLLOW` (and `O_NONBLOCK`), checked by `fstat` on that descriptor (type,
owner, link count, device) and changed with `fchmod` on it; nothing is changed
by path. Flutter (fvm) is not sealed: the `flutter` command opens its own
`bin/cache/lockfile` for writing. For fvm the manifest also leaves out what is in
each SDK's `versions/<v>/bin/cache` (Flutter's own cache: its lockfile, stamps
and downloaded artifacts), so what `flutter` writes there is not drift; the
rest of the SDK stays covered. The cache directory itself is recorded and,
whenever it is there, must be an owned, real directory on the install's device
(not a link, a FIFO or a file: `installation_flutter_cache_replaced`, a
modified install); whether it is there is not compared (Flutter makes it at its
first command). A receipt written before this rule lists that cache's contents
(and may or may not list the directory): it is not rewritten (its digest is
part of the execution fingerprint) but compared under the same rule, applied
to both sides, so the rule change alone is no drift. The manifest
records no write bit, so sealing never changes the identity: an install made
before sealing is sealed by its next verification in `Setups::poll_tool` and
keeps its receipt. Removal (eviction, and the clearing of an unreceipted root)
gives directories their owner's write bit back before it moves or empties them.
Internal file links are recorded; Corepack external script links are accepted
only when the exact target is a separately declared external identity. Manager,
Node, target script and link identity are all retained. Installed payloads are
bounded to 131072 entries, 8 GiB read and a 32 MiB encoded receipt. The API is
synchronous: the caller must place this bounded blocking I/O under its owned
blocking-work/drain mechanism, not spawn detached work.

`detect` reads validated receipts and actual bytes only. A missing root is
Missing; an incomplete, corrupt, changed or unreceipted root is Unknown, never
Installed. No manager command runs. Receipt validation repeats before activation
and reuse. Failed/crashed installs never produce success; their exact partial
root must be explicitly cleaned by its owner before retry. There is no recursive
rollback or cleanup of other worktrees. Detect is plan-directed; discovering and
reconstructing the inventory of plans after restart is an integration duty.
Exact artifact keys omit source contracts, allowing private reuse across runs;
activation binding still records each frozen source contract separately; actual
environment fingerprints remain stable across source commits with equal tools/env.

`Setups::poll_tool` verifies an installed root before it binds it, so a
consumer that finds the root modified never holds a reference to it; after the
bind it re-reads the receipt and looks again if it is not the one it verified.
A verification that finds the tree changed from its receipt
(`adapters::modified_installation`: drift, a path gone (ENOENT, ENOTDIR,
ELOOP from any look: `lstat`, listing a directory, reading a link, opening a
file, in the probe too), added files, special files, hard links, escaping or
dangling links, foreign or shared-writable entries, Flutter's cache directory
replaced, a missing or non-executable tool) discards that install and installs
it again, at most once per preparation. The consumer does that as the one
remover of the process (a pass, an installer finishing a removal and a
consumer share one flag; while another holds it, the consumer is pending and
looks again): in one transaction its own reference goes, and so do those of
the consumers bound by the same installer's hand-off that were not given the
root yet; the root is claimed `evicting`, with a claim number from a counter
that only grows, only if it is `live` and no other attempt, warm-up or builder
references it; and the references of the templates made on it go too. Those
templates are moved out of the store while the flag is held (nothing can
install the root again meanwhile), and the root is then removed as a pass
removes one: holding its `install.lock`, the remover renames it only while the
row is still `evicting` with the number it read, a root already gone is
forgotten (never put back to `live`), and forgetting or putting back a row
matches the number. Other I/O failures (`installation_tree_unreadable`: EIO,
EACCES, ...) fail the preparation without discarding anything. A consumer that
finds the root claimed by another consumer (or installed again since it
looked) is pending: its next poll joins or starts the one installer, which
waits for the removal. An
installer waiting for a removal that was claimed but not finished (busy
`install.lock`, or a crash) finishes it itself under the gates of a pass, and
its own builder directory does not hold that pass. A root another attempt,
warm-up or builder references is kept and the preparation fails with a reason
to retry. A fresh install that is modified again fails as before. Unreadable or
foreign receipts, unsafe roots and changed external identities are never
cleared. The worker logs each discard with the tool and version.

`activate` handles a complete single-tool contract without baselines.
`activate_set` requires every frozen selection exactly once, validates all
receipts and declared baseline observations, and returns one immutable env for
both setup and consumers. It preserves the base profile fingerprint separately,
binds shell identity/setup policy/actual installations/environment into the actual
execution fingerprint, independent of captured source commits. A separate
binding digest retains the frozen source/profile/scope/contract. Consumer HOME,
XDG directories and TMPDIR remain those of the operator base Profile; private
installer HOME is used only during explicit preparation/finalization.
Conflicting manager env fails closed: separate Corepack homes for two different
package-manager selections are currently unsupported. No selection is silently
dropped. Tasks cannot supply these activation overrides through the wire.

## Public command routing

`TaskSpec` and `AttemptPayload` optionally carry a versioned `FrozenBundle`:
the source-bound frozen contract and every original resolution evidence. The
absent field preserves legacy serialization and hashes. Exact typed source pins
can be sealed offline. Ranges and aliases require a coherent trusted local
inventory or one authenticated read-only worker proposal, tried by configured
priority and worker ID. Versions from different workers are never combined.
Unknown required baselines block capture. Project commands do not guess CI matrix
or secret-derived values.

`frozen_toolchains_v1` must be negotiated. Both durable database schema fences
prevent older owners from silently dropping constraints. Parent proposal IO runs
outside admission and database ownership with a source lifetime guard. It never
uploads source or installs. Workers derive manager paths and environment locally
and verify the captured source declarations before installation.

The complete resolved set is rebuilt into trusted requests before polling the
shared `Setups` lifecycle. Project setup builders and consumers receive the same
activation environment, shell and execution fingerprint. The accepted base
profile stays separate; effective fingerprints feed template, history and
artifact identity. Submitted environments cannot change protected activation
variables, including `GOTOOLCHAIN`. Private durable bindings are checked before
new launches; recovery inspects identities without repairing drift. Running
supervisors retain their existing adoption path. Forecast and inspection never
install.

Actual manager/Docker acceptance remains outside private fake-manager tests.
Bundled Dart matching, installed-version enumeration, reusable installation timing
telemetry and `workers diff`/`sync` remain separate work.

Primary recipe references: [node-build usage](https://github.com/nodenv/node-build#usage),
[rustup environment](https://rust-lang.github.io/rustup/environment-variables.html),
[mise install-into](https://mise.jdx.dev/cli/install-into.html),
[mise environment](https://mise.jdx.dev/configuration/environment-variables.html),
[FVM commands](https://fvm.app/documentation/guides/basic-commands),
[Corepack commands and environment](https://github.com/nodejs/corepack#utility-commands).
The operator executable byte identities pin the actual installed manager release;
unsupported CLI versions fail preparation rather than fall back to other flags.

## Worker-local registry (S20c infrastructure)

`toolchain::registry::Registry` retains a private `state/toolchains.toml` snapshot
for one resident lifetime. Changes require operator drain/restart; request building
and detection do not reread configuration, run discovery commands, create directories,
install, or modify manager defaults. The checked worker factory supplies its existing
trusted `Profile` and measured execution fingerprint to `Registry::load`; it must first
obtain the canonical private tool root from `Setups::private_tool_root`. No task or wire
input may supply this configuration or the measured fingerprint.

The schema is version 1, with `active_profile`, local `profile_definition`, and a
`recipes` array. Each recipe has `tool`, closed `kind` (`Nodenv`, `Rustup`, `Mise`,
`Fvm`, `Corepack`), absolute canonical `manager`, `dependencies`, `search_path`,
optional `rust_host` (required for Rustup), explicit concrete `inventory`, and optional
`resolved_inputs` mapping aliases to inventory versions. Nodenv requires a trusted executable `node-build` dependency; Corepack requires
a trusted executable `node` dependency. Unknown fields, duplicate tool recipes,
unsupported kind/tool pairs and invalid paths are rejected. There are no shell,
installer argv, task environment or project path fields. The configuration is read
through one no-follow descriptor and must be an owned private singly linked regular
file, at most 64 KiB; recipes are limited to 32 and each inventory to 256 versions.
A missing file yields an unconfigured registry; malformed supplied configuration fails
closed. Manager/dependency identities are captured and revalidated when planning.

### Installed rustup toolchains (no configuration)

Without any recipe, a worker counts a Rust version as available when the user's
own rustup already has that toolchain for the worker's host (spec 22.1). The
profile lists `$RUSTUP_HOME/toolchains` (default `~/.rustup`) read-only, skips
links, non-directories and other hosts, and probes at most 16 candidates
(`stable-<host>` first, then version-named highest first, then other channels) with the bounded `rustc -V` /
`cargo -V` probe, sharing one 8 s bound. It never runs `rustup`, installs,
updates or writes there. The toolchains and their rustc/cargo identities are part
of the profile report and fingerprint; the first report's set is the baseline,
so a removed or changed toolchain is drift and a new one waits for a restart.
A recipe wins: only when the registry is absent or refuses with a native-allowing
reason does worker resolution pick the highest detected version in range
(`worker_detected_rustup_v1` evidence). Activation puts that toolchain's `bin`
first on PATH (after managed installs) and sets `RUSTUP_TOOLCHAIN` to its name.
The channel `stable` resolves only to the detected `stable-<host>` toolchain's
version (recorded in `resolved_inputs`), never to `rustup default` or the PATH
`rustc`; the bundle then pins that version, so every worker of the run serves the
same one. Other channels are not resolved from detection.

### Installed versions of other tools (no configuration)

The same rules cover node, python, go and ruby versions the user's own version
managers already have (spec 22.1). The profile lists, read-only, mise installs
(`$MISE_DATA_DIR`, else `$XDG_DATA_HOME/mise`, else `~/.local/share/mise`,
`installs/<tool>/<version>`), nodenv (`$NODENV_ROOT` or `~/.nodenv`), nvm
(`$NVM_DIR` or `~/.nvm`, `versions/node/v<version>`) and Homebrew
(`$HOMEBREW_PREFIX`, else the prefix of each `brew` on the profile PATH,
`Cellar/node[@N]`).
It skips links and non-directories, probes at most 32 candidates (highest
version first) with each tool's own bounded version probe under one 8 s bound,
and never runs a manager, installs or writes. The detected versions (`installs`)
are part of the profile report and fingerprint with the same baseline and drift
rules. Worker resolution uses them only where no recipe serves
(`worker_detected_install_v1` evidence); activation puts the version's `bin`
first on PATH.

### Installing a missing exact version (no configuration)

Without a recipe for the tool, the registry takes the user's own `mise` (node,
python, go, ruby) and `rustup` (rust) from the profile PATH as installers
(`Registry::install_request`; spec 22.1). Only a file of exactly that name,
also after links are resolved, is taken; it is never run at discovery, only its
byte identity captured. It reuses the Mise and Rustup rows above unchanged:
`install-into` with every mise directory and HOME under the private root, or
`toolchain install` with a private RUSTUP_HOME/CARGO_HOME. The install-lock,
receipt, admission and setup singleflight rules are those of any recipe; the
roots are ordinary `toolchains/<identity>/` roots, bounded and removed by spec
25.7 (b), and are the only installs ever removed. An installer serves only a
selection the frozen contract already holds, whatever evidence selected it; it
never resolves a range, channel or alias. Callers ask it last: recipe, then the
native or detected tool, then the installer, so a version the worker has is
never installed again. The preparation probe and the forecast follow the same
order; the forecast counts an installer request as a pending install unless the
last completed profile report already has the version. A worker without mise is
refused with the install hint (`MISE_INSTALL_HINT`), and the environment report
carries a `mise` helper row (`present` or absent) that `workers diff` and
`doctor` show.

### Tools and components that setup steps install (spec 22.1)

`taiki-e/install-action` (`with: tool:` or the `@<tool>` reference) and the
`components:` input of `dtolnay/rust-toolchain` are requirements of the task
whose job has the step (`Requirement::Setup`, `Requirement::Component`), read by
`src/ci/setup_tools.rs`. A worker meets a tool when an executable of that name
is in a directory of its profile PATH (`path_tools`: `cargo-*` and
`PATH_TOOL_NAMES`, listing and metadata only, not part of the fingerprint), and
a component when a detected rustup toolchain lists it in
`lib/rustlib/components` (read-only; with a frozen rust version, the toolchain
of that version). Only reports with `setup_tools_v1` meet them. A task no
worker serves is unplaceable at submit with the reason. Names a worker cannot
report, expressions, and pinned versions are notices. belt does not install
these yet: a private `cargo install --locked --root` under a
`toolchains/<identity>/` root with the receipt, lock and 25.7 (b) rules is the
next step. It never writes `~/.cargo/bin` or the user's rustup.

Inventory is operator authorization to prepare a concrete version, not evidence that
it is installed or available from a remote server. Local resolution chooses the highest
matching authorized version and binds evidence to the recipe's inventory authority digest;
aliases require explicit `resolved_inputs`. Expressions and version-file expressions always
require original parent evidence attesting the captured CI context; a static local
expression mapping cannot select a matrix leg. An existing frozen selection
requires its original `ResolutionEvidence`: the bridge validates the full source contract
and selection, requires the selected version in the local inventory, and preserves the
parent catalog, alias evidence and authority without substituting local mappings.
`PreparationRequest` derives its local definition and base execution identity from the
retained trusted worker inputs; the frozen parent definition remains capture provenance.
The exact plan key and private root come from the closed adapter plan. Source-independent
artifact reuse retains separate source-bound request evidence.

`Registry::detect` validates the exact request binding and only checks that plan's private
adapter receipt/tree. It does not recursively discover manager catalogs. Unconfigured,
unsupported, resolution-required, unauthorized versions, manual requirements, missing
receipts and unknown/drift states remain distinct; the registry never advertises
`auto_installable` native observations. Public routing uses explicit preparation
eligibility and baseline checks. Installed-version enumeration, `workers diff`/`sync`
and installation timing telemetry remain separate. Host installation and network
acceptance are outside this slice.

A valid baseline-only tool returns `BaselineCheckRequired`, not an invalid-capture
error or an install request. Worker routing first compares frozen baselines
with actual base observations under the frozen match policy. A match needs no installer;
mismatch or unknown can exclude the candidate or block with `environment_mismatch`.
The registry does not synthesize explicit requirements from baselines.

Multi-tool callers must finish a coherent resolution phase before polling or installing
any tool. A request used to resolve the first tool may contain an intermediate frozen
contract with later tools still unselected. Retain each tool's original evidence, finish
all selections, then rebuild every request from the complete final frozen contract using
`request(final_frozen, tool, Some(original_evidence))`. All plans passed to activation must
contain the same complete frozen contract. Evidence contract digests clear all selections,
so this rebuild preserves the original authority. Do not begin installation with an
intermediate request and later change that consumer's binding to a completed contract.

**belt installs missing `cargo-*` tools (adapter `Cargo`).** A worker that
reports `setup_cargo_install_v1` also meets a `cargo-*` requirement it lacks
when the task's bundle selects rust. After the toolchains are prepared, the
agent asks the registry for `cargo_request`: the plan runs the activated
rust's real `cargo` (a rustup proxy is refused) as
`cargo install --locked --root <root>/payload <crate>` with CARGO_HOME,
CARGO_TARGET_DIR, HOME and TMPDIR inside the root. The root is
`toolchains/<identity>/`, identity = crate + cargo/rustc file identities +
rust version, and uses the same install lock, receipt, root binding, GC and
size bound as every other managed root (spec 25.7 (b)). After a successful
install `cargo/` and `tmp/` are removed. No version probe runs; the receipt
stands on the tree identity of the installed executable.
`adapters::with_setup_tools` puts each root's `bin` first on PATH and folds
the receipts into the installation identity and execution fingerprint.
Placement prefers workers that already have every setup tool on PATH.
`~/.cargo/bin` is never written.
