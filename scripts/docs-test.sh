#!/usr/bin/env bash
# Check the links between the documents and the structure of the code in seconds: rustc builds these
# test files, which use the standard library alone, without pqflow or DataFusion. Then test the hook that
# keeps agents to dev/run, what CI runs for a change, and the check that a change comes with its
# documentation, and lint the scripts.
set -euo pipefail
cd "$(dirname "$0")/.."

out="$(mktemp -d)"
trap 'rm -rf "$out"' EXIT
export CARGO_MANIFEST_DIR="$PWD"
for name in doc_links layers structure; do
  rustc --test --edition 2021 -o "$out/$name" "tests/it/$name.rs"
  "$out/$name"
done
python3 .claude/hooks/use-dev-run.py --test
shellcheck --severity=warning dev/run dev/*.sh scripts/*.sh

jobs() { # file expected
  local names
  names="$(dev/run jobs - <<< "$1" | python3 -c 'import json, sys
print(*(job["name"] for job in json.load(sys.stdin)), sep=", ")')"
  [[ "$names" == "$2" ]] || { echo "CI would run '$names' for $1, not '$2'" >&2; exit 1; }
}
jobs README.md ""
jobs docs/commands.md "tests"
jobs tests/it/gcs.rs "tests, gcs"
jobs src/connectors/databases/postgres.rs "tests, features, postgres"
jobs Dockerfile "features"
jobs src/outputs/state.rs "tests, s3 gcs azure upgrade, cluster"
jobs Cargo.lock "tests, features, s3 gcs azure odbc adbc upgrade, postgres mysql clickhouse mssql mongodb cassandra oracle, cluster"

# The next release can be made: its version has notes, and only a tag of that version gets them.
scripts/release-notes.sh > /dev/null
! scripts/release-notes.sh v0.0.0 2> /dev/null || { echo "release-notes.sh accepts another version's tag" >&2; exit 1; }

needed() { # body file...
  local body="$1"
  shift
  printf '%s\n' "$@" | PR_BODY="$body" scripts/docs-needed.sh > /dev/null 2>&1
}
refused() { ! needed "$@" || { echo "docs-needed.sh accepts: $*" >&2; exit 1; }; }
reason="Docs: not needed, because only a comment changed."
refused "" src/main.rs
refused "" src/main.rs docs/sources.md CHANGELOG.md
refused "" src/main.rs docs/commands.md
refused "Docs: not needed, because" src/main.rs
refused "<!-- $reason -->" src/main.rs
needed "" src/main.rs docs/commands.md CHANGELOG.md
needed "" README.md tests/it/run.rs
# A long text after the reason: nothing may depend on reading all of it.
needed "$reason"$'\n'"$(printf '%0100000d' 0)" src/main.rs
needed "Why"$'\r\n'"$reason"$'\r\n' src/main.rs
