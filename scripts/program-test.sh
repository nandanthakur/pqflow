#!/usr/bin/env bash
# Test the released program itself, as a program in its image: the suites test a debug build with every feature.
# It has to
#   - read a table of Postgres and one of MySQL, publish them, and read back what it published;
#   - go on with a project that the last release built, without building anything again (tests/it/upgrade.rs);
#   - have no symbols.
# `dev/run program` builds the image and calls this, and so does image.yml before it publishes one. Needs Docker
# and `file`. Everything it starts is removed at the end.
#
#   scripts/program-test.sh IMAGE
set -euo pipefail
cd "$(dirname "$0")/.."
image="${1:?an image}"

project="pqflow-program-$$"
# dev/compose.yml has the last release, and servers that take no port of this machine. It wants these.
export PQFLOW_DEV_DIR=/work PQFLOW_DEV_IMAGE=none PQFLOW_DEV_MINIO_IMAGE=none PQFLOW_DEV_GCS_IMAGE=none
export COMPOSE_PROFILES=postgres,mysql,upgrade
compose() { docker compose --progress quiet -p "$project" -f docker-compose.yml -f dev/compose.yml "$@"; }
out="$(mktemp -d)"
trap 'rm -rf "$out"; compose down --volumes --timeout 2 > /dev/null 2>&1' EXIT
say() { printf '\n== %s\n' "$*"; }
die() { echo "program-test.sh: $*" >&2; exit 1; }

say "no symbols"
container="$(docker create "$image")"
docker cp --quiet "$container:/usr/local/bin/pqflow" "$out/pqflow"
docker rm "$container" > /dev/null
kind="$(file -b "$out/pqflow")"
echo "$kind"
[[ "$kind" == *", stripped"* ]] || die "the program has its symbols"

say "databases"
compose up -d --wait postgres mysql
databases() { # project arguments...
  docker run --rm --network "${project}_default" --user root -v "$PWD/tests/fixtures/program:/fixture:ro" \
    -e POSTGRES='postgres://pqflow_reader:pq%2Fflow%40reader@postgres:5432/pqflow_test?sslmode=disable' \
    -e POSTGRES_BI='postgres://pqflow_writer:pq%2Fflow%40writer@postgres:5432/pqflow_test?sslmode=disable' \
    -e MYSQL='mysql://pqflow_reader:pq%2Fflow%40reader@mysql:3306/pqflow_test?sslmode=preferred' \
    -e MYSQL_BI='mysql://pqflow_writer:pq%2Fflow%40writer@mysql:3306/bi?sslmode=preferred' \
    --entrypoint sh "$image" -ec 'cp -r "/fixture/$1" /tmp/project; cd /tmp/project; shift; pqflow "$@"' sh "$@"
}
databases publish run
for database in postgres mysql; do
  databases published query "SELECT concat(id, ' ', coalesce(CAST(amount AS VARCHAR), '-'), ' ', \
    coalesce(country, '-')) AS found FROM $database ORDER BY id" > "$out/found"
  sed -n 's/^| \([0-9].*[^ ]\) *|$/\1/p' "$out/found" | diff tests/fixtures/program/expected.txt - \
    || die "$database has other rows than were published"
  echo "$database has the rows"
done

say "a project of the last release"
compose up -d last-release
[[ "$(docker wait "$(compose ps -aq last-release)")" == 0 ]] || { compose logs last-release; die "the last release failed"; }
upgraded() { docker run --rm --user root -v "${project}_upgrade:/upgrade" --entrypoint "$1" "$image" "${@:2}"; }
upgraded pqflow -p /upgrade/project run --results /upgrade/results.json
upgraded cat /upgrade/results.json > "$out/results.json"
# The names in REBUILT_ONCE and NEVER_SKIPPED.
allowed="$(sed -nE '/^const (REBUILT_ONCE|NEVER_SKIPPED)/,/;$/p' tests/it/upgrade.rs | grep -o '"[a-z_]*"' | tr -d '"' | sort)"
[[ -n "$allowed" ]] || die "tests/it/upgrade.rs names no models"
built="$(python3 -c 'import json, sys
print(*sorted(m["name"] for m in json.load(open(sys.argv[1]))["models"] if m["status"] != "skipped"), sep="\n")' "$out/results.json")"
diff <(echo "$allowed") <(echo "$built") || die "these models were built, and not those that tests/it/upgrade.rs names"
say "the program passed"
