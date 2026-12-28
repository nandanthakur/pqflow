#!/usr/bin/env bash
# Check the links between the documents and the structure of the code in seconds: rustc builds these
# test files, which use the standard library alone, without pqflow or DataFusion. Then test the hook that
# keeps agents to dev/run, what CI runs for a change and what it repeats, and the check that a change comes with its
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
shellcheck --severity=warning dev/run dev/*.sh dev/bin/* scripts/*.sh

jobs() { # file expected
  local names
  names="$(dev/run jobs - <<< "$1" | python3 -c 'import json, sys
print(*(job["name"] for job in json.load(sys.stdin)), sep=", ")')"
  [[ "$names" == "$2" ]] || { echo "CI would run '$names' for $1, not '$2'" >&2; exit 1; }
}
jobs README.md ""
jobs docs/commands.md "lints, tests"
jobs tests/it/gcs.rs "lints, gcs"
jobs src/connectors/databases/postgres.rs "lints, tests, features, features 2, postgres mixed"
jobs Dockerfile "features, features 2"
jobs deploy/terraform/aws/main.tf "terraform"
jobs src/outputs/state.rs "lints, tests, s3 gcs azure upgrade, cluster-1, cluster-2"
jobs Cargo.lock "lints, tests, no features, features, features 2, s3 gcs azure odbc adbc upgrade mssql mongodb oracle, postgres mysql cassandra clickhouse mixed, cluster-1, cluster-2, terraform"

# The key of CI's cache changes with what compiling depends on, and with nothing else: a needless new one
# compiles every package again, and a missing one keeps a cache that lacks some.
copy="$out/copy"
key() { # sed-expression file, or nothing for the files as they are
  rm -rf "$copy"
  mkdir -p "$copy/dev"
  cp dev/run dev/Dockerfile dev/ballista.Dockerfile dev/ld.sh dev/compose.yml "$copy/dev"
  cp Cargo.toml Cargo.lock Dockerfile docker-compose.yml "$copy"
  if [[ $# -gt 0 ]]; then
    sed -i "$1" "$copy/$2"
    ! cmp -s "$2" "$copy/$2" || { echo "'$1' changes nothing in $2" >&2; exit 1; }
  fi
  "$copy/dev/run" cache-key
}
now="$(key)"
[[ "$now" =~ ^[0-9a-f]+-[0-9a-f]+$ ]] || { echo "not a key: '$now'" >&2; exit 1; }
cache() { # same|packages|tools sed-expression file
  local new changed=same
  new="$(key "$2" "$3")"
  [[ "${new#*-}" == "${now#*-}" ]] || changed=packages
  [[ "${new%-*}" == "${now%-*}" ]] || changed=tools
  [[ "$changed" == "$1" ]] || { echo "'$2' in $3 changes '$changed' of the cache's key, not '$1'" >&2; exit 1; }
}
cache same '1a # A comment.' dev/Dockerfile
cache same 's/^FROM rust:.*/&\n# A comment./' dev/Dockerfile
cache same 's/lld shellcheck/lld jq shellcheck/' dev/Dockerfile
cache same 's/^ARG MINIO_RELEASE=.*/&-next/' dev/Dockerfile
cache same 's|\(ghcr.io/.*/pqflow:v\).*|\199.0.0|' dev/compose.yml
cache same '/^name = "pqflow"$/,/^version/s/^version = .*/version = "99.0.0"/' Cargo.lock
cache same 's/^version = .*/version = "99.0.0"/' Cargo.toml
cache tools 's/^ARG RUST_VERSION=.*/ARG RUST_VERSION=1.0.0/' dev/Dockerfile
cache tools 's/^ARG DEBIAN_RELEASE=.*/ARG DEBIAN_RELEASE=trixie/' dev/Dockerfile
cache tools 's/libprotobuf-dev/& libpq-dev/' dev/Dockerfile
cache tools 's/CARGO_PROFILE_DEV_DEBUG=0/CARGO_PROFILE_DEV_DEBUG=1/' dev/Dockerfile
cache tools 's/^debug = .*/debug = 2/' Cargo.toml
cache packages 's/^\( *FEATURES: \).*/\1sqlite/' dev/compose.yml
cache packages 's/^ARG FEATURES=.*/ARG FEATURES="sqlite"/' Dockerfile
cache packages '/^name = "datafusion"$/,/^version/s/^version = .*/version = "99.0.0"/' Cargo.lock
cache packages 's/^sqlite = \[/&"duckdb", /' Cargo.toml

scripts/ci-test.sh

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
