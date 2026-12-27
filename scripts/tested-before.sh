#!/usr/bin/env bash
# Whether a pull request has tested exactly the files of HEAD, a merge on `main`. Prints the address of the run
# of `tests` that did, or fails and says why not. tests.yml asks this before `main` tests them again, so any
# doubt, and any error of GitHub's, is a no.
#
# The job `checks` of a pull request leaves an artifact `tested-<files>-<base>` when everything passed: the tree
# that was tested, and the commit it was compared with to choose the tests. Without the second, a pull request
# on top of another branch would count, which only tests what it adds to that branch.
#
# Needs GITHUB_REPOSITORY, `gh` with a token that reads runs, and the history of `main`.
set -euo pipefail

no() { echo "not tested before: $*" >&2; exit 1; }

branch="$(git rev-parse --quiet --verify 'HEAD^2')" || no "HEAD is no merge"
files="$(git rev-parse 'HEAD^{tree}')"
[[ "$files" == "$(git rev-parse 'HEAD^2^{tree}')" ]] || no "the merge has other files than the branch"

runs="$(gh api "repos/$GITHUB_REPOSITORY/actions/workflows/tests.yml/runs?head_sha=$branch&event=pull_request&status=success" \
  --jq '.workflow_runs[] | select(.head_repository.full_name == env.GITHUB_REPOSITORY) | "\(.id) \(.html_url)"')" \
  || no "GitHub doesn't say which runs $branch had"
[[ -n "$runs" ]] || no "$branch has no run that passed"

while read -r id address; do
  names="$(gh api "repos/$GITHUB_REPOSITORY/actions/runs/$id/artifacts?per_page=100" \
    --jq '.artifacts[] | select(.expired | not) | .name')" || no "GitHub doesn't say what $address left"
  while IFS= read -r name; do
    [[ "$name" == "tested-$files-"* ]] || continue
    if git merge-base --is-ancestor "${name##*-}" 'HEAD^1' 2> /dev/null; then
      echo "$address"
      exit
    fi
  done <<< "$names"
done <<< "$runs"
no "no run of $branch compared these files with a commit of main"
