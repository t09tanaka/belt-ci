# Security policy

This policy covers everything built from this repository: the `belt` CLI
(crate `belt-ci`) and the crates under `crates/` (`fast-worktree`,
`local-ci`, `portool`, `task-traffic-controller`).

## Supported versions

The project is before 1.0. Security fixes go into the next release of the
affected crate; earlier releases are not patched.

| Crate | Supported |
| --- | --- |
| `belt-ci` | the latest release (currently 0.6.x) |
| `fast-worktree`, `local-ci`, `portool`, `task-traffic-controller` | the latest release of each |

Upgrade to the latest release before reporting, if you can, to check that the
problem is still there.

## Reporting a vulnerability

Do not open a public issue, pull request or discussion for a vulnerability.

Report it privately with GitHub's private vulnerability reporting: on the
repository's **Security** tab, choose **Report a vulnerability**. The report
stays visible only to you and the maintainer, and becomes a draft security
advisory that we can work on together.

If that button is not available, open an issue that only asks for a private
contact, without any detail of the problem.

Please include what you can of:

- the affected crate and version (`belt --version`), OS and architecture;
- what an attacker can do, and what they need first (a worker in the group,
  write access to a repository that runs `belt ci`, a local account, ...);
- steps or a proof of concept that reproduce it;
- any fix or mitigation you have in mind.

## What to expect

These are targets for a project maintained by one person, not guarantees:

- an acknowledgement within 7 days;
- a first assessment (whether it is a vulnerability, and how severe) within
  14 days;
- a fixed release as soon as one is ready, aiming at 30 days for a high or
  critical severity and 90 days for the rest; you hear how it is going in the
  meantime.

We publish a GitHub security advisory (and request a CVE where it applies)
when the fixed release is out, and credit you unless you ask us not to.
Please keep the details private until then, or until 90 days after your
report, whichever comes first; tell us if you need another date.

## Scope

In scope: the code in this repository and what it does with your machines,
workers, secrets and source, for example the worker link over `ssh`, the
cluster key and secret bundles, log masking, and what a CI job can reach.

Out of scope: vulnerabilities in a dependency that do not affect how this
project uses it (report those upstream; we take the fixed version), and
problems that need an attacker who already controls your user account on a
machine of the group.
