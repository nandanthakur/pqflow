#!/usr/bin/env bash
# For a tag: print the id of the run of `image` on `main` that built, tested and published exactly this commit,
# so that a release publishes that instead of building it again. Waits for a run that hasn't finished. Fails, and
# says why, when there is none to use, and then the tag builds everything itself.
#
#   scripts/release-run.sh COMMIT
#
# Needs GITHUB_REPOSITORY and `gh` with a token that reads runs. RELEASE_WAIT is the seconds between two
# looks, and RELEASE_LOOKS how many there are.
set -euo pipefail
commit="${1:?the commit of the tag}"

no() { echo "nothing to publish yet: $*" >&2; exit 1; }

# Longer than a run takes, with its time in the queue.
for ((look = 0; look < ${RELEASE_LOOKS:-180}; look++)); do
  run="$(gh api "repos/$GITHUB_REPOSITORY/actions/workflows/image.yml/runs?head_sha=$commit&event=push&branch=main" \
    --jq '[.workflow_runs[] | select(.head_repository.full_name == env.GITHUB_REPOSITORY and .event == "push" and .head_branch == "main")][0]
      | select(.) | "\(.id) \(.head_sha) \(.status) \(.conclusion)"')" || no "GitHub doesn't answer"
  [[ -n "$run" ]] || no "main has no run for $commit"
  read -r id sha status conclusion <<< "$run"
  [[ "$sha" == "$commit" ]] || no "run $id is of $sha"
  if [[ "$status" == completed ]]; then
    [[ "$conclusion" == success ]] || no "run $id ended with $conclusion"
    names="$(gh api "repos/$GITHUB_REPOSITORY/actions/runs/$id/artifacts?per_page=100" \
      --jq '.artifacts[] | select(.expired | not) | .name')" || no "GitHub doesn't say what run $id left"
    for name in linux-amd64 linux-arm64 macos-arm64; do
      grep -qxF "program-$name" <<< "$names" || no "run $id has no program for $name any more"
    done
    echo "$id"
    exit
  fi
  echo "run $id is $status" >&2
  sleep "${RELEASE_WAIT:-30}"
done
no "run $id takes too long"
