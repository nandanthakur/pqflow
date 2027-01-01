-- Loaded once into the test database (docker-compose.yml, tests/server_sources.rs).
-- The tests only read, as a login that may do nothing else.
CREATE ROLE pqflow_reader LOGIN PASSWORD 'pq/flow@reader';
CREATE ROLE pqflow_writer LOGIN PASSWORD 'pq/flow@writer';
CREATE TYPE mood AS ENUM ('ok', 'bad');

CREATE TABLE orders (
    id integer PRIMARY KEY,
    amount numeric(10, 2),
    placed timestamp,
    seen timestamptz,
    day date,
    country varchar(10),
    paid boolean
);
INSERT INTO orders VALUES
    (1, NULL, '2026-01-05 10:00:00.123456', '2026-01-05 10:00:00+02', '2026-01-05', 'DE', true),
    (2, 3.25, '2026-01-06 11:30:00', NULL, '2026-01-06', 'de', false),
    (3, 7, NULL, '2026-01-07 12:00:00+00', NULL, NULL, NULL),
    (4, 12345678.90, '9999-12-31 23:59:59', '9999-12-31 00:00:00+00', '9999-12-31', 'FR', true);

CREATE TABLE kinds (
    small smallint, big bigint, r real, d double precision, bare numeric, wide numeric(50, 2),
    bytes bytea, id uuid, doc jsonb, tags text[], m mood, t time, fixed char(4), "Odd ""name" text
);
INSERT INTO kinds VALUES (
    -7, 9007199254740993, 1.5, 0.1, 12.345, 123456789012345678901234567890123456789012.25,
    '\x00ff', '00000000-0000-0000-0000-000000000001', '{"a": 1}', '{x,y}', 'bad', '08:30', 'ab', 'q'
);

-- An answer long enough to be cut in the middle.
CREATE TABLE many AS
    SELECT id, 'a note that makes the row longer, so that the answer has some megabytes'::text AS note FROM generate_series(1, 50000) AS id;

CREATE TABLE empty_table (id integer, note text);
CREATE TABLE endless (d date);
INSERT INTO endless VALUES ('infinity');
CREATE TABLE "Mixed" (id integer);
INSERT INTO "Mixed" VALUES (42);
CREATE SCHEMA shop;
CREATE TABLE shop.items (id integer);
INSERT INTO shop.items VALUES (1), (2);

-- Reading the row with id 1 fails, so a query works only when its filter ran here.
CREATE VIEW guarded AS
    SELECT id, country, day, placed, 10 / (id - 1) AS q FROM orders;

-- Its row comes after three seconds.
CREATE VIEW slow AS SELECT 1 AS id, pg_sleep(3)::text AS waited;

GRANT USAGE ON SCHEMA shop TO pqflow_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public, shop TO pqflow_reader;

-- For tests/publish.rs: may create tables in one schema and touch nothing else.
CREATE SCHEMA bi;
GRANT USAGE, CREATE ON SCHEMA bi TO pqflow_writer;
