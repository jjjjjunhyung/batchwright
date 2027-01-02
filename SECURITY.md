# Security policy

## Reporting a vulnerability

Report a vulnerability privately, through
[GitHub's private vulnerability reporting](https://github.com/jjjjjunhyung/batchwright/security/advisories/new),
not in a public issue. Say what goes wrong and how to bring it about, with the
versions of the crate and of the database.

Reports that matter most here:

- a value from a job, such as a name, a key or an item, that becomes part of a
  statement instead of a value in it;
- a run that one job can change although it belongs to another;
- anything of an item that is stored or printed where the documentation does
  not say so. The reason of a rejected item can contain data of the item, and
  `docs/tables.md` says that.

## Supported versions

The latest release. [docs/stability.md](docs/stability.md#repairs) says what
holds once there is a 2.0.
