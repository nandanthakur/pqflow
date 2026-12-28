#!/usr/bin/env bash
# Whether the public Rust interface still has everything the last release had, with cargo-semver-checks.
# The source of that release comes as a tar archive, from `dev/run interface`:
#
#   git archive v<version> Cargo.toml Cargo.lock src | scripts/interface-test.sh v<version>
#
# A break passes when CHANGELOG.md says so, with a heading "Breaking" above the last release: under
# "Next", or under the new version in the pull request that makes the release. The version in Cargo.toml
# can't excuse one, as only a release raises it.
#
# cargo-semver-checks would compile DataFusion for each of the two versions, in a folder of its own.
# Here rustdoc describes both with the packages that are compiled already, which takes seconds. Features
# add nothing public, so it is the build without any. `internals` is hidden, and hidden items don't count.
set -euo pipefail
cd "$(dirname "$0")/.."

last="$1"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
mkdir "$tmp/last"
tar -x -C "$tmp/last"

# The JSON of rustdoc is for tools, and only for those that ask with this variable. Cargo and the build
# scripts of packages must not see it, or they would compile everything again.
cat > "$tmp/rustdoc" << 'EOF'
#!/usr/bin/env bash
case " $* " in
  *" --crate-name "*)
    export RUSTC_BOOTSTRAP=1
    exec rustdoc "$@" -Zunstable-options --output-format json --document-hidden-items --cap-lints allow
    ;;
  *) exec rustdoc "$@" ;;
esac
EOF
chmod +x "$tmp/rustdoc"

describe() { # folder result
  local made="${CARGO_TARGET_DIR:-target}/doc/pqflow.json"
  rm -f "$made"
  # The flag, which means nothing, is another one each time. Cargo doesn't name this build after the checkout, and
  # would take that of another one, which may run this now, for its own.
  RUSTDOCFLAGS="--cfg=described=\"$2\"" RUSTDOC="$tmp/rustdoc" cargo doc --quiet --lib --no-deps --locked --manifest-path "$1/Cargo.toml"
  mv "$made" "$2"
}
describe "$tmp/last" "$tmp/last.json"
describe . "$tmp/now.json"

# `minor`: nothing may break. What is new is no finding.
if cargo semver-checks --release-type minor \
  --baseline-rustdoc "$tmp/last.json" --current-rustdoc "$tmp/now.json"; then
  exit 0
fi
version="${last#v}"
if sed -n "/^## Next\$/,/^## ${version//./\\.}\$/p" CHANGELOG.md | grep -x '### Breaking' > /dev/null; then
  echo "It breaks what $last had, and CHANGELOG.md has a list of what breaks. Check that this is on it."
  exit 0
fi
cat >&2 << EOF
The Rust interface breaks for a program that uses $last. Keep what it had, or list the change in
CHANGELOG.md under "Breaking" of "Next", with what to do about it. docs/compatibility.md has the rules.
EOF
exit 1
