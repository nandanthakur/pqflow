# Security

## Reporting a vulnerability

Please report it privately:
[open a security advisory](https://github.com/nandanthakur/pqflow/security/advisories/new). Only the
maintainers can read it. Don't open an issue, a discussion or a pull request about it before there is a
fix.

Say which version and command you used, what an attacker needs to have, and what they get. A small
project that shows it helps most. Leave out real credentials and data.

You get the answer in the advisory. When the fix is released, the advisory is published, with your
name if you want that.

## Versions with fixes

Fixes go into `main` and the next release. Older releases don't get them.

## What counts

`pqflow.toml` and the models are code: pqflow runs their SQL with the credentials it was started with.
Whoever can write them can read and write what those credentials allow, so only run projects you trust.
That is how pqflow works, and not a vulnerability.

These are, for example:

- a password, token or key that pqflow prints, logs, or writes to an output, the state file, the
  catalog or the metrics
- a connection that skips the check of a certificate it promises to check
- data in a source or an output that makes pqflow run commands, or write outside the output folder
- a problem in the released image, or in the workflows that build it

Known vulnerabilities in dependencies that can't be fixed yet are in [`deny.toml`](deny.toml), each with
its reason. One of them affects users: only read
[SQLite files](docs/sources.md) from people you trust.

[Running in production](docs/production.md) says how to give pqflow its credentials and which rights it
needs.
