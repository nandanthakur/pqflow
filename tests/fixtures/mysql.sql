-- Loaded once into the test database (docker-compose.yml, tests/server_sources.rs).
-- The source tests only read, as a login that may do nothing else.
SET sql_mode = '';
CREATE DATABASE IF NOT EXISTS shop;
CREATE USER 'pqflow_reader'@'%' IDENTIFIED BY 'pq/flow@reader';

CREATE TABLE orders (
    id int PRIMARY KEY,
    amount decimal(10, 2),
    placed datetime(6),
    seen timestamp NULL,
    day date,
    country varchar(10),
    paid boolean
) DEFAULT CHARSET = utf8mb4;
SET time_zone = '+02:00';
INSERT INTO orders VALUES
    (1, NULL, '2026-01-05 10:00:00.123456', '2026-01-05 10:00:00', '2026-01-05', 'DE', true),
    (2, 3.25, '2026-01-06 11:30:00', NULL, '2026-01-06', 'de', false),
    (3, 7, NULL, '2026-01-07 14:00:00', NULL, NULL, NULL),
    (4, 12345678.90, '9999-12-31 23:59:59', NULL, '9999-12-31', 'FR', true);

CREATE TABLE kinds (
    small smallint, big bigint, r float, d double, huge bigint unsigned, wide decimal(50, 2),
    bytes varbinary(10), doc json, m enum('ok', 'bad'), t time, fixed char(4), flags bit(8),
    y year, zero date, `odd ``name` text, latin varchar(10) CHARACTER SET latin1
) DEFAULT CHARSET = utf8mb4;
INSERT INTO kinds VALUES (
    -7, 9007199254740993, 1.5, 0.1, 18446744073709551615,
    123456789012345678901234567890123456789012.25,
    x'00ff', '{"a": 1}', 'bad', '08:30', 'ab', 5, 2026, '0000-00-00', 'q', ''
);
UPDATE kinds SET latin = CONVERT(x'636166c3a9' USING utf8mb4);

-- An answer long enough to be cut in the middle.
CREATE TABLE many (id int, note text);
SET SESSION cte_max_recursion_depth = 50000;
INSERT INTO many
    WITH RECURSIVE n (id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n WHERE id < 50000)
    SELECT id, 'a note that makes the row longer, so that the answer has some megabytes' FROM n;

CREATE TABLE empty_table (id int, note text);
CREATE TABLE places (id int, spot point);
CREATE TABLE shop.items (id int);
INSERT INTO shop.items VALUES (1), (2);

-- Reading the row with id 1 fails, so a query works only when its filter ran here.
CREATE FUNCTION refuse(id int) RETURNS int DETERMINISTIC
    RETURN IF(id = 1, (SELECT 1 UNION SELECT 2), id);
CREATE VIEW guarded AS SELECT id, country, day, placed, refuse(id) AS q FROM orders;

GRANT SELECT, EXECUTE ON pqflow_test.* TO 'pqflow_reader'@'%';
GRANT SELECT ON shop.* TO 'pqflow_reader'@'%';

-- What the publishing tests write to, as a login that may do nothing else.
CREATE DATABASE bi;
CREATE USER 'pqflow_writer'@'%' IDENTIFIED BY 'pq/flow@writer';
GRANT ALL ON bi.* TO 'pqflow_writer'@'%';
