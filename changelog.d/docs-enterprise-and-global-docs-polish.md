### Changed

- The README is rewritten in English for new users: what belt is, a quick
  start (`cargo install`, `belt init`, `belt ci`, a `pre-push` hook written
  by hand), an architecture diagram, a feature comparison with
  GitHub-hosted runners and `act`, the measured numbers the repository holds,
  and links to the embedded tools under `crates/`. Stale text (the "in
  development" status, `NOT_IMPLEMENTED` commands, follow-up work that has
  since shipped, and a library note after the license) is gone.
- New English guides in `docs/`: `getting-started.md`, `architecture.md`,
  `security.md` (trust model, keys, SSH, secrets, policy, audit, supply
  chain, and a SOC 2 / ISO 27001 mapping that states belt is not certified),
  `enterprise-deployment.md` (systemd and launchd, firewall and SSH, key
  rotation, metrics, audit export, upgrades), `github-actions-compatibility.md`
  (what `belt ci` runs, skips and refuses) and `wsl2.md` (the Linux build in
  WSL2, which the project does not test).
