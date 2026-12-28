-- Loaded once into the test database (docker-compose.yml, tests/it/server_sources.rs).
-- The tests of sources only read, as a login that may do nothing else, not even change a setting.
USE pqflow_test;
CREATE DATABASE shop;
CREATE USER pqflow_reader IDENTIFIED BY 'pq/flow@reader' SETTINGS readonly = 1;
GRANT SELECT ON pqflow_test.* TO pqflow_reader;
GRANT SELECT ON shop.* TO pqflow_reader;

CREATE TABLE orders (
    id UInt32, amount Nullable(Decimal(10, 2)), placed Nullable(DateTime64(6, 'UTC')),
    seen Nullable(DateTime('Europe/Berlin')), day Nullable(Date32),
    country LowCardinality(Nullable(String)), paid Nullable(Bool)
) ENGINE = MergeTree ORDER BY id;
INSERT INTO orders VALUES
    (1, NULL, '2026-01-05 10:00:00.123456', '2026-01-05 09:00:00', '2026-01-05', 'DE', true),
    (2, 3.25, '2026-01-06 11:30:00', NULL, '2026-01-06', 'de', false),
    (3, 7, NULL, '2026-01-07 13:00:00', NULL, NULL, NULL),
    (4, 12345678.90, '2299-12-31 23:59:59', NULL, '2299-12-31', 'FR', true);

-- One row of the lowest values, one of the highest, and one of NULLs where they are allowed.
CREATE TABLE kinds (
    n UInt8, i8 Nullable(Int8), i16 Nullable(Int16), i32 Nullable(Int32), i64 Nullable(Int64),
    i128 Nullable(Int128), i256 Nullable(Int256),
    u8 Nullable(UInt8), u16 Nullable(UInt16), u32 Nullable(UInt32), u64 Nullable(UInt64),
    u128 Nullable(UInt128), u256 Nullable(UInt256),
    f32 Nullable(Float32), f64 Nullable(Float64), b16 Nullable(BFloat16),
    d9 Nullable(Decimal(9, 2)), d76 Nullable(Decimal(76, 3)),
    day Nullable(Date), day32 Nullable(Date32), dt Nullable(DateTime('Asia/Tokyo')),
    dt3 Nullable(DateTime64(3, 'Asia/Tokyo')), dt7 Nullable(DateTime64(7, 'Asia/Tokyo')),
    dt9 Nullable(DateTime64(9, 'UTC')),
    fixed Nullable(FixedString(5)), low LowCardinality(String),
    e Nullable(Enum8('ok' = 1, 'bad' = -2)),
    id Nullable(UUID), ip4 Nullable(IPv4), ip6 Nullable(IPv6),
    list Array(Nullable(String)), pairs Map(String, UInt8), both Tuple(UInt8, String),
    biggest SimpleAggregateFunction(max, Nullable(UInt32)),
    `odd \`name\\` String, twice UInt16 ALIAS n * 2, unseen UInt8 EPHEMERAL
) ENGINE = MergeTree ORDER BY n;
INSERT INTO kinds VALUES
    (1, -128, -32768, -2147483648, -9223372036854775808,
     '-170141183460469231731687303715884105728',
     '-57896044618658097711785492504343953926634992332820282019728792003956564819968',
     0, 0, 0, 0, 0, 0, -1.5, 0.1, 1.5, -9999999.99,
     '-9999999999999999999999999999999999999999999999999999999999999999999999999.999',
     '1970-01-01', '1900-01-01', '1970-01-01 09:00:00', '1900-01-01 12:00:00.001',
     '1970-01-01 09:00:00.0000001', '1970-01-01 00:00:00.000000001',
     'DE', 'x', 'bad', '00000000-0000-0000-0000-000000000001', '10.0.0.1', '::1',
     ['a', NULL], {'k': 1}, (1, 'x'), 7, 'q');
INSERT INTO kinds VALUES
    (2, 127, 32767, 2147483647, 9223372036854775807,
     '170141183460469231731687303715884105727',
     '57896044618658097711785492504343953926634992332820282019728792003956564819967',
     255, 65535, 4294967295, 18446744073709551615,
     '340282366920938463463374607431768211455',
     '115792089237316195423570985008687907853269984665640564039457584007913129639935',
     1.5, 1e300, -2, 9999999.99,
     '9999999999999999999999999999999999999999999999999999999999999999999999999.999',
     '2149-06-06', '2299-12-31', '2106-02-07 15:28:15', '2299-12-31 23:59:59.999',
     '2262-01-01 09:00:00.1234567', '2262-04-11 23:47:16.854775807',
     'café', 'y', 'ok', 'ffffffff-ffff-ffff-ffff-ffffffffffff',
     '255.255.255.255', 'ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff',
     [], {}, (255, ''), 4294967295, '');
INSERT INTO kinds (n) VALUES (3);

-- Outside the years a nanosecond timestamp holds.
CREATE TABLE far (d DateTime64(7, 'UTC')) ENGINE = MergeTree ORDER BY d;
INSERT INTO far VALUES ('2299-01-01 00:00:00');

-- Bytes that are not UTF-8.
CREATE TABLE raw (s String) ENGINE = MergeTree ORDER BY s;
INSERT INTO raw SELECT unhex('ff00');

-- 2000 batches of 100 rows, many of them in one piece of the answer.
CREATE VIEW drops AS
    SELECT number AS id, toString(number) AS note FROM numbers(200000) SETTINGS max_block_size = 100;

-- An answer long enough to be cut in the middle.
CREATE VIEW many AS
    SELECT toInt32(number + 1) AS id, concat('a note that makes the row longer, so that the answer has some megabytes', toString(cityHash64(number))) AS note
    FROM numbers(50000);

CREATE TABLE empty_table (id Nullable(Int32), note Nullable(String)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE places (id UInt8, spot AggregateFunction(sum, UInt64)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE shop.items (id Int32) ENGINE = MergeTree ORDER BY id;
INSERT INTO shop.items VALUES (1), (2);

-- Reading the row with id 1 fails, so a query works only when its filter ran here.
CREATE VIEW guarded AS SELECT id, country, day, placed, id + throwIf(id = 1) AS q FROM orders;

-- For publishing: the grants that docs/outputs.md names, and those for what the tests do as a user.
CREATE DATABASE bi;
CREATE DATABASE bi_memory ENGINE = Memory;
CREATE USER pqflow_writer IDENTIFIED BY 'pq/flow@writer';
GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE, ALTER ADD COLUMN, ALTER DELETE ON bi.* TO pqflow_writer;
GRANT ALTER CONSTRAINT, ALTER INDEX ON bi.* TO pqflow_writer;
GRANT SELECT ON bi_memory.* TO pqflow_writer;
-- The grants that were enough before a publish sent only the changed rows.
CREATE USER pqflow_writer_former IDENTIFIED BY 'pq/flow@writer';
GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE, ALTER ADD COLUMN ON bi.* TO pqflow_writer_former;
