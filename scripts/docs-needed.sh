#!/usr/bin/env bash
# Whether a change comes with its documentation. It reads the names of the changed files, one per
# line, and fails when dev/docs.map names pages for one of them and none of those is among them, or when
# src/ changed and CHANGELOG.md didn't:
#
#   git diff --name-only origin/main | scripts/docs-needed.sh
#
# A change that users and contributors can't notice needs neither. Its pull request says so, on a line
# of its own, and PR_BODY has that text:
#
#   Docs: not needed, because the output is the same and only faster.
set -euo pipefail
cd "$(dirname "$0")/.."

changed="$(cat)"
missing=""
while IFS= read -r file; do
  while read -r pattern pages; do
    # shellcheck disable=SC2053  # a pattern
    [[ -n "$pattern" && "$pattern" != \#* && "$file" == $pattern ]] || continue
    # shellcheck disable=SC2086  # a list of names
    if ! grep -qxF "$(printf '%s\n' $pages)" <<< "$changed"; then
      missing="$missing"$'\n'"  $file: ${pages// / or }"
    fi
    break
  done < dev/docs.map
done <<< "$changed"
if grep -q '^src/' <<< "$changed" && ! grep -qxF CHANGELOG.md <<< "$changed"; then
  missing="$missing"$'\n'"  src/: CHANGELOG.md, a line under \"Next\""
fi
[[ -n "$missing" ]] || exit 0

body="${PR_BODY:-}"
# Not through a pipe: `grep` ends at the first match, and what still writes to it would then fail.
if reason="$(grep -m 1 -E '^Docs: not needed, because .{10,}' <<< "${body//$'\r'/}")"; then
  echo "$reason"
  exit 0
fi
cat >&2 << EOF
These files changed, and no page that describes them did:$missing
Update them, or say in the pull request, on a line of its own:
  Docs: not needed, because <the reason>
EOF
exit 1
