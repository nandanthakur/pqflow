#!/usr/bin/env bash
# Whether two checkouts that use `dev/run` in turn and at the same time each lint, build and run their own code,
# although they share the compiled packages: `dev/run checkouts`. It runs on the machine itself, not in the container.
#
# The two are folders with the `dev/` of this one and a package that is called pqflow as well, but uses no other,
# so that it compiles in a second. Their files are the same but for a name, and older than every build, which
# is how it looks to Cargo when two worktrees were made before the first of them was tested.
set -euo pipefail
cd "$(dirname "$0")/.."

tmp="$(cd "$(mktemp -d)" && pwd -P)"
trap 'rm -rf "$tmp"' EXIT
# The user in the container is another one.
chmod 755 "$tmp"

fail() {
  echo "checkouts-test.sh: $1" >&2
  [[ $# -lt 2 ]] || cat "$2" >&2
  exit 1
}

make_checkout() { # name
  local dir="$tmp/$1"
  mkdir -p "$dir/src" "$dir/tests/it"
  cp -R dev docker-compose.yml "$dir"
  {
    printf '[package]\nname = "pqflow"\nversion = "0.0.0"\nedition = "2021"\n\n[features]\n'
    sed -n 's/^ *FEATURES: //p' dev/compose.yml | tr , '\n' | sed 's/$/ = []/'
  } > "$dir/Cargo.toml"
  printf 'version = 4\n\n[[package]]\nname = "pqflow"\nversion = "0.0.0"\n' > "$dir/Cargo.lock"
  echo "pub const CHECKOUT: &str = \"$1\";" > "$dir/src/lib.rs"
  cat > "$dir/src/main.rs" << 'RUST'
fn main() {
    println!("{}", pqflow::CHECKOUT);
}
RUST
  # The wait is for the other one to build its program while this one's test runs.
  cat > "$dir/tests/it/main.rs" << RUST
#[test]
fn only_in_$1() {
    std::thread::sleep(std::time::Duration::from_secs(2));
    let program = std::process::Command::new(env!("CARGO_BIN_EXE_pqflow"))
        .output()
        .unwrap();
    assert_eq!(pqflow::CHECKOUT, "$1");
    assert_eq!(String::from_utf8(program.stdout).unwrap().trim(), "$1");
}
RUST
  find "$dir" -exec touch -t 202001010000 {} +
}

runs_its_own() { # name
  local log="$tmp/$1.log"
  "$tmp/$1/dev/run" test --test it > "$log" 2>&1 || fail "the test of '$1' failed" "$log"
  grep -q "^test only_in_$1 \.\.\. ok" "$log" || fail "'$1' ran the tests of another checkout" "$log"
}

make_checkout one
make_checkout two

# In turn, and back to the first, whose files didn't change.
for name in one two one; do runs_its_own "$name"; done

runs_its_own one & first=$!
runs_its_own two & second=$!
status=0
wait "$first" || status=1
wait "$second" || status=1
[[ "$status" == 0 ]] || fail "not at the same time"

lint() { "$tmp/$1/dev/run" exec cargo clippy --all-targets --locked -- -D warnings > "$tmp/$1.log" 2>&1; }
echo 'pub fn checkout() -> &'"'"'static str { return CHECKOUT; }' >> "$tmp/two/src/lib.rs"
touch -t 202001010000 "$tmp/two/src/lib.rs"
lint one || fail "the lints of 'one' failed" "$tmp/one.log"
! lint two || fail "the lints of 'two' passed, as those of another checkout do" "$tmp/two.log"
grep -q needless_return "$tmp/two.log" || fail "the lints of 'two' failed for another reason" "$tmp/two.log"

# What was built of a checkout goes when its folder is gone, and nothing else does.
builds() { # checkout
  # shellcheck disable=SC2016  # for the shell in the container
  "$tmp/one/dev/run" exec sh -c '
    { ls -d "/cache/target/work/$1"; grep -lx "/work/$1" /cache/target/debug/build/pqflow/*/checkout; } 2> /dev/null | wc -l
  ' sh "$1" 2> "$tmp/builds.log" | tr -d ' '
}
id_of_one="$(cd "$tmp/one" && pwd -P | cksum | cut -d' ' -f1)"
id_of_two="$(cd "$tmp/two" && pwd -P | cksum | cut -d' ' -f1)"
one="$(builds "$id_of_one")" two="$(builds "$id_of_two")"
[[ "$one" -gt 1 && "$two" -gt 1 ]] || fail "no builds of 'one' ($one) or 'two' ($two) are known" "$tmp/builds.log"
mv "$tmp/two" "$tmp/gone"
[[ "$(builds "$id_of_two")" == 0 ]] || fail "the builds of 'two' stayed when it was gone" "$tmp/builds.log"
[[ "$(builds "$id_of_one")" == "$one" ]] || fail "builds of 'one' went with those of 'two'" "$tmp/builds.log"

echo "each checkout ran its own tests, program and lints, and what was built of one that is gone was removed"
