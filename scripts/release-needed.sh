#!/usr/bin/env bash
# Whether a pull request changes what a release is built from, compared with a commit: a dependency, a feature,
# the compiler, the Dockerfile, or how CI builds and tests it. Succeeds if so, and when it can't tell. pqflow's
# own version is no reason, and neither is its code, which `main` builds.
set -euo pipefail
base="${1:?the commit to compare with}"

yes() { echo "a release build is needed: $*"; exit 0; }

git diff --quiet --no-renames "$base" HEAD -- .github/workflows/image.yml scripts/release-\*.sh \
  scripts/program-test.sh tests/fixtures/program || yes "how it is built or tested changed"
before="$(mktemp -d)"
trap 'rm -rf "$before"' EXIT
git archive "$base" | tar -x -C "$before" || yes "$base can't be read"
# An older dev/run doesn't know the command.
old="$("$before/dev/run" release-key 2> /dev/null)" || yes "$base has no key"
[[ "$(dev/run release-key)" == "$old" ]] || yes "what it is made of changed"
echo "a release build isn't needed" >&2
exit 1
