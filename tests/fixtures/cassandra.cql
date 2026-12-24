-- What tests/it/cassandra_sources.rs reads. Loaded by cassandra.sh.
CREATE KEYSPACE pqflow_test WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
CREATE KEYSPACE private WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
CREATE TABLE private.salaries (id int PRIMARY KEY);
USE pqflow_test;

CREATE TYPE address (street text, zip int);
CREATE TABLE kinds (
  n int PRIMARY KEY,
  i8 tinyint, i16 smallint, i32 int, i64 bigint, f32 float, f64 double,
  dec decimal, big varint, ok boolean, words text, plain ascii, bin blob,
  day date, clock time, at timestamp, id uuid, made timeuuid, ip inet,
  list list<int>, tags set<text>, props map<text, int>, pair tuple<int, text>,
  home address, vec vector<float, 2>
);
INSERT INTO kinds (n, i8, i16, i32, i64, f32, f64, dec, big, ok, words, plain, bin, day, clock, at,
                   id, made, ip, list, tags, props, pair, home, vec)
VALUES (1, -128, -32768, -2147483648, -9223372036854775808, -3.4028235e38, -1.7976931348623157e308,
        -12345678901234567890123456789.0123456789012345678901234567890,
        -123456789012345678901234567890123456789012345678901234567890,
        false, '', 'a''b', 0x00ff, '0001-01-01', '00:00:00', '0001-01-01T00:00:00Z',
        00000000-0000-0000-0000-000000000001, 50554d6e-29bb-11e5-b345-feff819cdc9f, '10.0.0.1',
        [1, 2], {'b', 'a'}, {'x': 1, 'y': 2}, (1, 'one'), {street: 'Main', zip: 12345}, [1.5, -2]);
INSERT INTO kinds (n, i8, i16, i32, i64, f32, f64, dec, big, ok, words, plain, bin, day, clock, at,
                   id, made, ip, list, tags, props, pair, home, vec)
VALUES (2, 127, 32767, 2147483647, 9223372036854775807, NaN, Infinity,
        0.00000000000000000001, 7, true, '資料 café', '~', 0x, '9999-12-31',
        '23:59:59.999999999', '9999-12-31T23:59:59.999Z',
        ffffffff-ffff-4fff-bfff-ffffffffffff, 50554d6e-29bb-11e5-b345-feff819cdc9f, '2001:db8::1',
        [], {}, {}, (null, null), {street: null, zip: null}, [0, 0]);
INSERT INTO kinds (n) VALUES (3);

CREATE TABLE durations (id int PRIMARY KEY, took duration);
INSERT INTO durations (id, took) VALUES (1, 1h30m);

CREATE TABLE visits (page text PRIMARY KEY, hits counter);
UPDATE visits SET hits = hits + 5 WHERE page = 'home';

-- A partition key of two columns, then two clustering columns.
CREATE TABLE events (
  country text, day date, at timestamp, id int, amount decimal, note text,
  PRIMARY KEY ((country, day), at, id)
);
INSERT INTO events (country, day, at, id, amount, note)
VALUES ('DE', '2026-01-05', '2026-01-05T10:00:00.123Z', 1, 5.50, 'a');
INSERT INTO events (country, day, at, id, amount, note)
VALUES ('DE', '2026-01-05', '2026-01-05T12:00:00Z', 2, 10, 'it''s');
INSERT INTO events (country, day, at, id, amount)
VALUES ('DE', '2026-01-06', '2026-01-06T00:00:00Z', 3, 7.25);
INSERT INTO events (country, day, at, id, amount, note)
VALUES ('it''s', '2026-01-05', '2026-01-05T10:00:00Z', 4, 1, 'a');

CREATE TABLE empty_table (id int PRIMARY KEY, note text);
CREATE TABLE long (id int PRIMARY KEY, note text);
CREATE TABLE "Orders" ("Id" int PRIMARY KEY, "Unit ""Price""" int);
INSERT INTO "Orders" ("Id", "Unit ""Price""") VALUES (1, 9);

CREATE ROLE pqflow_reader WITH LOGIN = true AND PASSWORD = 'pq/flow@reader';
GRANT SELECT ON KEYSPACE pqflow_test TO pqflow_reader;
