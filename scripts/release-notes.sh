#!/usr/bin/env bash
# Print the notes of a release: the text of its version in CHANGELOG.md. With no argument, of the version in
# Cargo.toml. Fails when the tag isn't that version, or when the changelog says nothing about it, so
# image.yml asks for the notes before it builds anything.
#
#   scripts/release-notes.sh v<version>
set -euo pipefail
cd "$(dirname "$0")/.."

version="$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml | head -n 1)"
tag="${1:-v$version}"
if [[ "$tag" != "v$version" ]]; then
  echo "the tag is $tag, but Cargo.toml has the version $version" >&2
  exit 1
fi

# The links lead to files of the repository, and the notes are read somewhere else.
notes="$(awk -v heading="## $version" '
  $0 == heading { found = 1; next }
  /^## / { found = 0 }
  found
' CHANGELOG.md | sed "s|](\([a-zA-Z][^):]*\))|](https://github.com/nandanthakur/pqflow/blob/$tag/\1)|g")"
if [[ -z "${notes//[[:space:]]/}" ]]; then
  echo "CHANGELOG.md has no text under \"## $version\"" >&2
  exit 1
fi
printf '%s\n' "$notes"
