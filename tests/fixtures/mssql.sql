-- The SQL Server test database, one batch per `GO`. The image has no tool to load it, so the
-- tests do (tests/it/server_sources.rs), as the administrator, anew in each run. They read as a
-- login that may do nothing else.
-- What must start a batch is in an EXEC: the client puts its parameters in front.
IF DB_ID('pqflow_test') IS NOT NULL DROP DATABASE pqflow_test;
CREATE DATABASE pqflow_test COLLATE Latin1_General_100_CI_AS;
GO
IF SUSER_ID('pqflow_reader') IS NULL CREATE LOGIN pqflow_reader WITH PASSWORD = 'pq/flow@reader1A';
CREATE USER pqflow_reader FOR LOGIN pqflow_reader;
ALTER ROLE db_datareader ADD MEMBER pqflow_reader;
GO
EXEC('CREATE SCHEMA shop');
GO
CREATE TYPE phone FROM varchar(20);
GO
CREATE TABLE orders (
    id int PRIMARY KEY, amount decimal(10, 2), placed datetime2(6), seen datetimeoffset,
    day date, country varchar(10), paid bit
);
INSERT INTO orders VALUES
    (1, NULL, '2026-01-05T10:00:00.123456', '2026-01-05T10:00:00+02:00', '2026-01-05', 'DE', 1),
    (2, 3.25, '2026-01-06T11:30:00', NULL, '2026-01-06', 'de', 0),
    (3, 7, NULL, '2026-01-07T14:00:00+02:00', NULL, NULL, NULL),
    (4, 12345678.90, '9999-12-31T23:59:59', NULL, '9999-12-31', 'FR', 1);

-- One row of the lowest values, one of the highest and one of NULLs.
CREATE TABLE kinds (
    n int PRIMARY KEY, yes bit, tiny tinyint, small smallint, whole int, big bigint,
    r real, f float, d decimal(9, 2), wide decimal(38, 10), cash money, coins smallmoney,
    day date, t time, dt datetime, dt2 datetime2, small_dt smalldatetime, dto datetimeoffset,
    c char(4), nc nchar(4), vc varchar(10), nvc nvarchar(max), old text, nold ntext,
    x xml, id uniqueidentifier, b binary(2), vb varbinary(max), pic image, called phone,
    [odd ]]"name] int, twice AS n * 2, version rowversion
);
INSERT INTO kinds VALUES (
    1, 0, 0, -32768, -2147483648, -9223372036854775808, -1.5, 0.1, -9999999.99,
    -9999999999999999999999999999.9999999999, -922337203685477.5808, -214748.3648,
    '0001-01-01', '00:00:00', '1753-01-01T00:00:00', '0001-01-01T00:00:00', '1900-01-01T00:00:00',
    '0001-01-01T00:00:00+00:00', 'ab', N'é', 'caf' + CHAR(233), N'資料', 'long', N'длинный',
    '<a>1</a>', '00000000-0000-0000-0000-000000000001', 0x00ff, 0x, 0x01, '555', 7, DEFAULT
);
INSERT INTO kinds VALUES (
    2, 1, 255, 32767, 2147483647, 9223372036854775807, 1.5, 1e300, 9999999.99,
    9999999999999999999999999999.9999999999, 922337203685477.5807, 214748.3647,
    '9999-12-31', '23:59:59.9999999', '9999-12-31T23:59:59.997', '9999-12-31T23:59:59.9999999',
    '2079-06-06T23:59:00', '2026-01-05T10:00:00.1234567+02:00', '', N'', '', N'', '', N'',
    '', 'FFFFFFFF-FFFF-FFFF-FFFF-FFFFFFFFFFFF', 0x0100, 0x00ff, 0x, '', NULL, DEFAULT
);
INSERT INTO kinds (n) VALUES (3);

-- More digits than are read, each the lowest or highest that prints as the same time.
CREATE TABLE digits (id int, dt datetime, dt2 datetime2);
INSERT INTO digits VALUES
    (1, '2026-01-05T10:00:00.003', '2026-01-05T10:00:00.1234560'),
    (2, '2026-01-05T10:00:00.007', '2026-01-05T10:00:00.1234569'),
    (3, '2026-01-05T10:00:00.010', '2026-01-05T10:00:00.1234570');

-- An answer long enough to be cut in the middle.
CREATE TABLE many (id int, note varchar(100));
INSERT INTO many
    SELECT TOP (50000) ROW_NUMBER() OVER (ORDER BY (SELECT 1)), 'a note that makes the row longer, so that the answer has some megabytes'
    FROM sys.all_columns a CROSS JOIN sys.all_columns b;

CREATE TABLE empty_table (id int, note text);
CREATE TABLE places (id int, spot geography);
CREATE TABLE anything (id int, v sql_variant);
CREATE TABLE shop.items (id int);
INSERT INTO shop.items VALUES (1), (2);
GO
-- Reading the row with id 1 fails, so a query works only when its filter ran here.
EXEC('CREATE VIEW guarded AS SELECT id, country, day, placed, 10 / (id - 1) AS q FROM orders');
