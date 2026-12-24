#!/usr/bin/env bash
# Starts Cassandra with logins and rights, both off by default, and loads cassandra.cql: the
# image has no directory for fixtures. The table `ready` is the last thing it makes.
set -euo pipefail

sed -i 's/^authenticator: .*/authenticator: PasswordAuthenticator/; s/^authorizer: .*/authorizer: CassandraAuthorizer/' \
  /etc/cassandra/cassandra.yaml

admin() { cqlsh -u cassandra -p cassandra "$@"; }

load() {
  until admin -e 'DESCRIBE KEYSPACES' > /dev/null 2>&1; do sleep 1; done
  # A restarted container has them, and loading twice would count the counter twice.
  if admin -e 'DESCRIBE KEYSPACE pqflow_test' > /dev/null 2>&1; then return; fi
  admin -f /fixtures/cassandra.cql
  # More rows than a page of 5000 and a batch of 8192 hold.
  seq 20000 | sed 's/.*/&,note &/' | admin -e 'COPY pqflow_test.long (id, note) FROM STDIN'
  admin -e 'CREATE TABLE pqflow_test.ready (id int PRIMARY KEY)'
}
load &

exec docker-entrypoint.sh cassandra -f
