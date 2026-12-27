# Changelog

What a user of pqflow notices, by release. [What stays the same between releases](docs/compatibility.md) says
what a new version may change.

A pull request that changes `src/` adds a line to "Next": what is different, not how it was done, with a link to
the page that describes it. The headings, in this order, are **Breaking**, **Deprecated**, **Added**, **Changed** and
**Fixed**. Under Breaking, say what to do about it, and name models that are built once more.

## Next

### Fixed
- The columns of a JSON source have the same order in every build. With the feature `substrait` they
  were in the order of the file, so `SELECT *` gave another table than without it
  ([Sources](docs/sources.md))
- A folder in S3, Google Cloud Storage or Azure can be a source when its files are JSON, or CSV or Arrow files with the
  same columns. The run failed with "does not match the expected extension" ([Sources](docs/sources.md))

## 0.2.0

Databases, spreadsheets and web services as sources and destinations, tests during the run, and the Rust library:
[the notes of the release](https://github.com/nandanthakur/pqflow/releases/tag/v0.2.0), with what to do when you
upgrade from 0.1.0.

## 0.1.0

The first release: [its notes](https://github.com/nandanthakur/pqflow/releases/tag/v0.1.0).
