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

# A release of a commit.
commit="$(git rev-parse HEAD)"
export RELEASE_WAIT=0 RELEASE_LOOKS=3
release() { "$scripts/release-run.sh" "$commit" 2> "$out/why"; }
usable() { [[ "$(release)" == 9 ]] || fail "release-run.sh refuses $1: $(cat "$out/why")"; }
unusable() { ! release > /dev/null || fail "release-run.sh accepts $1"; }
programs="program-linux-amd64"$'\n'"program-linux-arm64"
answers head_sha "9 $commit completed success" artifacts "$programs"
usable "a run that passed"
answers head_sha "9 $start completed success" artifacts "$programs"
unusable "a run of another commit"
answers head_sha "9 $commit completed failure" artifacts "$programs"
unusable "a run that failed"
answers head_sha "9 $commit completed cancelled" artifacts "$programs"
unusable "a run that a newer commit replaced"
answers head_sha "9 $commit completed success" artifacts "program-linux-amd64"
unusable "a run whose programs are gone"
answers head_sha "" artifacts "$programs"
unusable "a commit without a run"
answers
unusable "an error of GitHub's"
answers head_sha "9 $commit in_progress null" artifacts "$programs"
unusable "a run that never ends"
grep -q "too long" "$out/why" || fail "release-run.sh doesn't wait for a run"

# Whether a pull request needs a release build. In a copy of what release-key reads.
cd "$scripts/.."
git init -q -b main "$out/project"
mkdir -p "$out/project/dev" "$out/project/scripts" "$out/project/src"
cp dev/run dev/Dockerfile dev/ballista.Dockerfile dev/ld.sh dev/compose.yml "$out/project/dev"
cp Cargo.toml Cargo.lock Dockerfile .dockerignore docker-compose.yml "$out/project"
cd "$out/project"
git config user.name test
git config user.email test@example.com
git config commit.gpgsign false
git add . && git commit -q -m start
base="$(git rev-parse HEAD)"
builds() { # yes|no why sed-expression file
  local found=no
  git reset -q "$base" && git checkout -q -- . && rm -f src/new.rs
  [[ -f "$4" ]] || touch "$4"
  sed "$3" "$4" > "$out/changed" && cat "$out/changed" > "$4"
  git add . && git commit -q --allow-empty -m change
  "$scripts/release-needed.sh" "$base" > /dev/null 2>&1 && found=yes
  [[ "$found" == "$1" ]] || fail "release-needed.sh says $found for $2"
}
builds no "nothing" "" Cargo.toml
builds no "a version" '/^name = "pqflow"$/,/^version/s/^version = .*/version = "99.0.0"/' Cargo.lock
builds no "code" "" src/new.rs
builds no "a comment" 's/^# syntax.*/&#/' Dockerfile
builds no "a server" 's/^  minio:$/  other:/' dev/compose.yml
builds yes "a dependency" '/^name = "datafusion"$/,/^version/s/^version = .*/version = "99.0.0"/' Cargo.lock
builds yes "a feature" 's/^ARG FEATURES=.*/ARG FEATURES="sqlite"/' Dockerfile
builds yes "the compiler" 's/^ARG RUST_VERSION=.*/ARG RUST_VERSION=1.0.0/' dev/Dockerfile
builds yes "the profile" 's/^strip = .*/strip = false/' Cargo.toml
builds yes "a step of the Dockerfile" 's/^CMD .*/CMD ["test"]/' Dockerfile
# A release sets the version wherever it is named, so in these files it would start a build.
version="$(sed -n 's/^version = "\(.*\)"$/\1/p' "$scripts/../Cargo.toml" | head -1)"
! grep -nF "$version" "$scripts"/release-*.sh "$scripts/program-test.sh" "$scripts/../.github/workflows/image.yml" >&2 \
  || fail "a file that decides how a release is built names pqflow's version"
"$scripts/release-needed.sh" 0123456789012345678901234567890123456789 > /dev/null 2>&1 \
  || fail "release-needed.sh says no for a commit it can't read"

# The weekly numbers.
line() { printf '| %-58s | %6s ms | %6s to %6s ms |\n' "$@"; }
{ echo "commit x"; line "Whole build" 100 90 110; line "  then nothing to do" 10 9 11; line "Many files" 50 49 52
  line "Whole build" 102 95 120; line "  then nothing to do" 10 9 11; line "Many files" 51 49 53; } > "$out/last"
{ line "Whole build" 104 90 115; line "  then nothing to do" 20 19 22; line "Many files" 25 24 26
  line "Whole build" 104 90 115; line "  then nothing to do" 20 19 22; line "Many files" 25 24 26; } > "$out/now"
numbers() { "$scripts/weekly-numbers.py" "$@"; }
weeks="$out/weeks"
mkdir -p "$weeks/2026-12-21"
numbers speed v0.3.0 "$out/last" "$out/now" > "$weeks/2026-12-21/speed.json" 2> "$out/table"
has() { grep -qF -- "$1" "$2" || fail "weekly-numbers.py doesn't say '$1' in: $(cat "$2")"; }
has "| Whole build | 101 ms | 104 ms | +3% (may be noise) |" "$out/table"
has "| Whole build, then nothing to do | 10 ms | 20 ms | +100% |" "$out/table"
has "| Many files | 50.5 ms | 25 ms | -50% |" "$out/table"
numbers history "$weeks" > "$out/history"
has "Not measured this time." "$out/history"
has "| 2026-12-21 | - | +100% Whole build, then nothing to do (v0.3.0) |" "$out/history"
echo '{"total": 90.0, "lines": 100, "files": {"src/a.rs": 80.0, "src/b.rs": 95.0}}' > "$weeks/2026-12-21/coverage.json"
mkdir "$weeks/2026-12-28"
echo '{"total": 91.5, "lines": 110, "files": {"src/a.rs": 70.0, "src/b.rs": 95.2}}' > "$weeks/2026-12-28/coverage.json"
numbers history "$weeks" > "$out/history"
has '| `src/a.rs` | 80.0% | 70.0% |' "$out/history"
! grep -qF '| `src/b.rs` | 95.0% | 95.2% |' "$out/history" || fail "weekly-numbers.py reports a change of 0.2 points"
has "| 2026-12-28 | 91.5% | - |" "$out/history"
