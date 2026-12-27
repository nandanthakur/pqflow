#!/usr/bin/env bash
# Test the scripts that decide what CI does, in a repository of their own and with a stand-in for `gh`. In a
# second or two, and without a server: scripts/docs-test.sh calls this.
set -euo pipefail
cd "$(dirname "$0")/.."
scripts="$PWD/scripts"

out="$(mktemp -d)"
trap 'rm -rf "$out"' EXIT
fail() { echo "ci-test.sh: $*" >&2; exit 1; }

# `gh api ADDRESS --jq ...` answers with the file whose name is in the address, as `--jq` would leave it.
mkdir "$out/bin" "$out/gh"
cat > "$out/bin/gh" <<'GH'
#!/usr/bin/env bash
for answer in "$GH_ANSWERS"/*; do
  [[ "$2" != *"$(basename "$answer")"* ]] || exec cat "$answer"
done
echo "gh: HTTP 502" >&2
exit 1
GH
chmod +x "$out/bin/gh"
export PATH="$out/bin:$PATH" GH_ANSWERS="$out/gh" GITHUB_REPOSITORY=owner/pqflow
answers() { # name text...
  rm -f "$out"/gh/*
  while [[ $# -gt 0 ]]; do printf '%s' "${2:+$2$'\n'}" > "$out/gh/$1"; shift 2; done
}

git init -q -b main "$out/repository"
cd "$out/repository"
git config user.name test
git config user.email test@example.com
git config commit.gpgsign false
commit() { echo "$1" > "$1"; git add "$1"; git commit -q -m "$1"; }
tree() { git rev-parse "$1^{tree}"; }

commit start
start="$(git rev-parse HEAD)"
git switch -q -c first && commit one
git switch -q -c second && commit two
git switch -q main && git merge -q --no-ff -m "Merge first" first
git switch -q second && git merge -q -m "Merge main" main
git switch -q main && git merge -q --no-ff -m "Merge second" second

before() { "$scripts/tested-before.sh" 2> "$out/why"; }
trusted() { [[ "$(before)" == https://run/7 ]] || fail "tested-before.sh refuses $1: $(cat "$out/why")"; }
refused() { ! before > /dev/null || fail "tested-before.sh accepts $1"; }
run="7 https://run/7"
answers head_sha "$run" artifacts "tested-$(tree HEAD)-$(git rev-parse HEAD^1)"
trusted "the same files, compared with the commit before"
answers head_sha "$run" artifacts "other"$'\n'"tested-$(tree HEAD)-$start"
trusted "the same files, compared with an older commit of main"
answers head_sha "$run" artifacts "tested-$(tree HEAD)-$(git rev-parse first)"
trusted "a base that main has through a merge"
answers head_sha "$run" artifacts "tested-$(tree HEAD)-$(git rev-parse second)"
refused "a base that main didn't have"
answers head_sha "$run" artifacts "tested-$(tree HEAD)-0123456789012345678901234567890123456789"
refused "a base that nobody knows"
answers head_sha "$run" artifacts "tested-$(tree HEAD^1)-$start"
refused "other files"
answers head_sha "$run" artifacts ""
refused "a run that left nothing"
answers head_sha ""
refused "a commit without a run that passed"
answers head_sha "$run"
refused "an error of GitHub's about the artifacts"
answers
refused "an error of GitHub's about the runs"
answers head_sha "$run" artifacts "tested-$(tree HEAD)-$start"
commit three
refused "a commit that is no merge"
git switch -q -c third HEAD^ && commit four
git switch -q main && git merge -q --no-ff -m "Merge third" third
answers head_sha "$run" artifacts "tested-$(tree HEAD)-$start"
refused "a merge with other files than its branch"
